# Файл: pa_strategy.py

import asyncio
import pandas as pd
import numpy as np
from datetime import datetime, timedelta, timezone
from binance.helpers import round_step_size
import os
import math

from config import state, STRATEGY_PARAMETERS, HISTORY_FILE
from logging_config import logger
# --- ИЗМЕНЕНО: Импортируем data_loader целиком
import data_loader 
from data_loader import calculate_atr, find_swings 
from utils import save_state_to_file

position_lock = asyncio.Lock()


def detect_123_pattern(swings, current_price):
    """Детектор паттерна 1-2-3. Возвращает тип паттерна и направление сделки."""
    if len(swings) < 3: return None, None
    s1, s2, s3 = swings.iloc[-1], swings.iloc[-2], swings.iloc[-3]
    if s3['type'] == 'low' and s2['type'] == 'high' and s1['type'] == 'low':
        if s1['price'] > s3['price'] and current_price > s2['price']:
            return "Bullish 1-2-3", "long"
    if s3['type'] == 'high' and s2['type'] == 'low' and s1['type'] == 'high':
        if s1['price'] < s3['price'] and current_price < s2['price']:
            return "Bearish 1-2-3", "short"
    return None, None

class PAStrategyExecutor:
    def __init__(self, state_instance, telegram_handler):
        self.state = state_instance
        self.telegram_handler = telegram_handler

    async def manage_active_positions(self, mark_prices_data: list):
        active_symbols = list(self.state.active_trades.keys())
        for price_data in mark_prices_data:
            symbol = price_data.get('s')
            if symbol not in active_symbols: continue

            trade = self.state.active_trades.get(symbol)
            if not trade: continue
            
            mark_price = float(price_data.get('p', 0))
            if mark_price == 0: continue

            direction = trade['direction']
            take_profit = trade['take_profit']
            stop_loss = trade['stop_loss']
            
            async with position_lock:
                trade = self.state.active_trades.get(symbol)
                if not trade: continue

                if STRATEGY_PARAMETERS["ENABLE_BREAKEVEN_STOP"] and not trade.get('is_breakeven', False):
                    be_trigger_price = trade.get('be_trigger_price')
                    if be_trigger_price:
                        if (direction == 'long' and mark_price >= be_trigger_price) or \
                           (direction == 'short' and mark_price <= be_trigger_price):
                            
                            trade['stop_loss'] = trade['entry_price']
                            trade['is_breakeven'] = True
                            stop_loss = trade['entry_price']
                            logger.info(f"🟢 {symbol}: Стоп-лосс переведен в безубыток на цену {trade['entry_price']}.")
                            await self.telegram_handler.send_notification_message(f"🟢 {symbol}: Стоп-лосс переведен в безубыток.")
                            save_state_to_file(self.state)
            
            reason_to_close = None
            if direction == 'long':
                if mark_price >= take_profit: reason_to_close = "Take Profit"
                elif mark_price <= stop_loss: reason_to_close = "Stop Loss" if not trade.get('is_breкеven') else "Breakeven"
            elif direction == 'short':
                if mark_price <= take_profit: reason_to_close = "Take Profit"
                elif mark_price >= stop_loss: reason_to_close = "Stop Loss" if not trade.get('is_breakeven') else "Breakeven"
            
            if reason_to_close:
                logger.info(f"Обнаружено условие закрытия для {symbol} по причине '{reason_to_close}' (Mark Price: {mark_price}).")
                async with position_lock:
                     if symbol in self.state.active_trades:
                        await self._close_position(symbol, reason=reason_to_close)

    # --- Функция обновления данных (Шаг 1) ---
    async def update_all_dataframes(self):
        """
        Загружает последнюю свечу для всех пар, добавляет ее в DataFrame
        и ПОЛНОСТЬЮ пересчитывает индикаторы (как в бекстере).
        """
        logger.debug("Начинаю обновление DataFrame новой свечой...")
        symbols = STRATEGY_PARAMETERS["TRADING_SYMBOLS"]
        tasks = [self._update_dataframe_for_symbol(symbol) for symbol in symbols]
        await asyncio.gather(*tasks)
        logger.debug("Обновление DataFrame завершено.")

    async def _update_dataframe_for_symbol(self, symbol):
        try:
            klines = await self.state.binance_client.futures_klines(
                symbol=symbol,
                interval=STRATEGY_PARAMETERS["SIGNAL_TIMEFRAME"],
                limit=2
            )
            
            # Берем последнюю (закрытую) свечу
            last_kline = klines[-1] 
            
            new_row_df = pd.DataFrame([last_kline], columns=['Time', 'open', 'high', 'low', 'close', 'volume', 'close_time', 'qav', 'num_trades', 'tbbav', 'tbqav', 'ignore'])
            new_row_df['Time'] = pd.to_datetime(new_row_df['Time'], unit='ms')
            new_row_df.set_index('Time', inplace=True)
            for col in ['open', 'high', 'low', 'close', 'volume']:
                new_row_df[col] = pd.to_numeric(new_row_df[col])
            
            df = self.state.candles_signal_tf.get(symbol)
            if df is None:
                logger.warning(f"DataFrame для {symbol} отсутствует в state.")
                return

            if new_row_df.index[0] not in df.index:
                logger.debug(f"Добавляю новую свечу для {symbol} ({new_row_df.index[0]})")
                
                # Добавляем новую свечу в DataFrame в памяти
                df = pd.concat([df, new_row_df])
                
                # Пересчитываем индикаторы
                df[f'ATR_{STRATEGY_PARAMETERS["ATR_PERIOD"]}'] = calculate_atr(df, STRATEGY_PARAMETERS["ATR_PERIOD"])
                if STRATEGY_PARAMETERS["USE_VOLUME_FILTER"]:
                    df['volume_ma'] = df['volume'].rolling(window=STRATEGY_PARAMETERS["VOLUME_MA_PERIOD"]).mean()
                
                # Сохраняем обновленный DataFrame в state
                self.state.candles_signal_tf[symbol] = df
                
                # --- ДОБАВЛЕНО: Дозапись новой свечи в Parquet-файл ---
                await data_loader.append_new_candle_to_file(symbol, new_row_df)
                # --- КОНЕЦ ДОБАВЛЕНИЯ ---
                
            else:
                logger.debug(f"Свеча для {symbol} ({new_row_df.index[0]}) уже присутствует.")

        except Exception as e:
            logger.error(f"Ошибка при обновлении DataFrame для {symbol}: {e}", exc_info=True)
            
    # --- Функция-оркестратор (Обычный режим) ---
    async def update_and_process_signals(self):
        """
        Шаг 1: Обновить все DataFrame последними свечами и пересчитать индикаторы.
        Шаг 2: Запустить поиск сигналов по обновленным данным.
        """
        await self.update_all_dataframes()
        await self.process_all_signals_on_kline_close()

    # --- НОВАЯ Функция-оркестратор (Режим еженедельного пересчета) ---
    async def perform_weekly_recalc_and_process_signals(self):
        """
        Шаг 1: Обновить данные (добавить последнюю свечу).
        Шаг 2: ВЫПОЛНИТЬ ПОЛНЫЙ ПЕРЕСЧЕТ кэша свингов.
        Шаг 3: Запустить поиск сигналов.
        """
        logger.info("--- 🗓️ НАЧИНАЮ ЕЖЕНЕДЕЛЬНЫЙ ПЕРЕСЧЕТ СВИНГОВ ---")
        
        # Шаг 1: Обновляем DataFrame (как обычно)
        await self.update_all_dataframes()
        
        # Шаг 2: Полный пересчет кэша свингов
        for symbol in STRATEGY_PARAMETERS["TRADING_SYMBOLS"]:
            if symbol in self.state.active_trades:
                logger.warning(f"Пересчет свингов для {symbol} пропущен, т.к. по нему есть активная сделка.")
                continue
            
            try:
                df = self.state.candles_signal_tf.get(symbol)
                if df is None or df.empty:
                    logger.warning(f"Нет данных для пересчета свингов {symbol}.")
                    continue
                
                logger.debug(f"Пересчитываю полный кэш свингов для {symbol} ({len(df)} свечей)...")
                # Используем find_swings из data_loader
                full_swings = data_loader.find_swings(df, STRATEGY_PARAMETERS["SWING_LOOKBACK"])
                self.state.swing_cache[symbol] = full_swings
                logger.info(f"✅ Полный кэш свингов для {symbol} обновлен ({len(full_swings)} свингов).")
            
            except Exception as e:
                 logger.error(f"Ошибка при полном пересчете свингов для {symbol}: {e}", exc_info=True)

        # Шаг 3: Обновляем метку времени и сохраняем
        self.state.last_full_recalc = datetime.now(timezone.utc)
        save_state_to_file(self.state)
        logger.info("--- 🗓️ ЕЖЕНЕДЕЛЬНЫЙ ПЕРЕСЧЕТ СВИНГОВ ЗАВЕРШЕН ---")
        
        # Шаг 4: Ищем сигналы (уже на 100% свежих данных)
        await self.process_all_signals_on_kline_close()


    async def process_all_signals_on_kline_close(self):
        potential_signals = []
        all_symbols = STRATEGY_PARAMETERS["TRADING_SYMBOLS"]
        batch_size = 20
        logger.info(f"Начинаю сканирование {len(all_symbols)} пар на ТФ {STRATEGY_PARAMETERS['SIGNAL_TIMEFRAME']}...")
        for i in range(0, len(all_symbols), batch_size):
            batch_symbols = all_symbols[i:i + batch_size]
            tasks = [self._find_signal_for_symbol(symbol) for symbol in batch_symbols]
            results = await asyncio.gather(*tasks)
            potential_signals.extend([s for s in results if s is not None])
        
        if not potential_signals:
            logger.info("Сканирование завершено. Новых сигналов не найдено.")
            return
        
        logger.info(f"Всего найдено {len(potential_signals)} потенциальных сигналов. Начинаю открытие позиций...")
        for signal in potential_signals:
            balance_increase = self.state.current_total_balance - self.state.initial_total_balance
            additional_positions = int(max(0, balance_increase) / STRATEGY_PARAMETERS["BALANCE_STEP_FOR_NEW_POSITION"])
            max_open_positions = STRATEGY_PARAMETERS["INITIAL_MAX_POSITIONS"] + additional_positions
            if len(self.state.active_trades) < max_open_positions:
                if signal['symbol'] not in self.state.active_trades:
                    await self._open_position(signal)
            else:
                logger.info(f"Все {max_open_positions} торговых слотов заняты. Сигнал по {signal['symbol']} пропущен.")
                break

    # --- "Гибридный" расчет свингов (Без изменений) ---
    async def _find_signal_for_symbol(self, symbol):
        try:
            df = self.state.candles_signal_tf.get(symbol)
            if df is None or len(df) < 50:
                logger.warning(f"Недостаточно данных в DataFrame для анализа {symbol}.")
                return None

            # --- "ГИБРИДНАЯ" ЛОГИКА (Быстро + Точно) ---

            # 1. Определяем "горячую зону" - участок, который мы ПЕРЕСЧИТЫВАЕМ
            HOT_ZONE_WINDOW = 1000

            # 2. Получаем "холодные" (замороженные) свинги из кэша
            cached_swings = self.state.swing_cache.get(symbol)
            if cached_swings is None:
                logger.warning(f"Кэш свингов для {symbol} пуст. Пропускаем...")
                return None

            # 3. Берем всю историю (кроме последней свечи)
            history_df = df.iloc[:-1]
            if history_df.empty:
                return None
            
            # Проверяем, достаточно ли истории для выделения "горячей" зоны
            if len(history_df) < HOT_ZONE_WINDOW:
                hot_df = history_df
            else:
                hot_df = history_df.iloc[-HOT_ZONE_WINDOW:]
            
            # 5. Считаем "свежие" свинги ТОЛЬКО по "горячей" зоне
            fresh_swings = data_loader.find_swings(hot_df, STRATEGY_PARAMETERS["SWING_LOOKBACK"])

            # 6. Определяем, где "отрезать" кэш
            merge_timestamp = hot_df.index[0]
            
            # 7. Берем из кэша только те свинги, что были ДО начала "горячей" зоны
            valid_cached_swings = cached_swings[cached_swings.index < merge_timestamp]
            
            # 8. "Склеиваем" старые замороженные и свежие пересчитанные свинги
            final_swings_to_check = pd.concat([valid_cached_swings, fresh_swings])
            
            # 9. Очищаем "шов"
            final_swings_to_check.sort_index(inplace=True)
            final_swings_to_check = final_swings_to_check[~final_swings_to_check.index.duplicated(keep='last')]
            final_swings_to_check = final_swings_to_check[final_swings_to_check['type'] != final_swings_to_check['type'].shift(1)]

            # 10. Обновляем кэш в state (для следующей итерации)
            self.state.swing_cache[symbol] = final_swings_to_check

            # 11. Берем последнюю свечу для проверки
            last_candle = df.iloc[-1]
            
            # 12. Детектор использует свинги из прошлого и цену закрытия текущей свечи
            pattern_found, trade_type = detect_123_pattern(swings=final_swings_to_check, current_price=last_candle['close'])
            
            # --- КОНЕЦ ГИБРИДНОЙ ЛОГИКИ ---
            
            if pattern_found:
                if STRATEGY_PARAMETERS["USE_VOLUME_FILTER"]:
                    vol_ma = last_candle['volume_ma']
                    vol_factor = STRATEGY_PARAMETERS["VOLUME_CONFIRMATION_FACTOR"]
                    if pd.isna(vol_ma) or last_candle['volume'] < (vol_ma * vol_factor):
                        logger.info(f"Сигнал по {symbol} отфильтрован по объему.")
                        return None
                
                entry_price = last_candle['close']
                atr_value = last_candle[f'ATR_{STRATEGY_PARAMETERS["ATR_PERIOD"]}']
                
                sl_lookback_slice = df.iloc[-(STRATEGY_PARAMETERS["SL_LOOKBACK_CANDLES"]+1) : -1]
                
                if sl_lookback_slice.empty:
                    logger.warning(f"Недостаточно данных для SL lookback у {symbol}")
                    return None

                if trade_type == 'long':
                    strategy_stop_loss = sl_lookback_slice['low'].min() - atr_value
                else:
                    strategy_stop_loss = sl_lookback_slice['high'].max() + atr_value

                risk_per_unit = abs(entry_price - strategy_stop_loss)
                if risk_per_unit <= 1e-9: return None

                rr_ratio = STRATEGY_PARAMETERS["RISK_REWARD_RATIO"]
                take_profit = entry_price + (risk_per_unit * rr_ratio) if trade_type == 'long' else entry_price - (risk_per_unit * rr_ratio)
                
                max_tp_dist = STRATEGY_PARAMETERS["MAX_TP_DISTANCE_PERCENT"]
                if abs(take_profit - entry_price) / entry_price > max_tp_dist:
                    logger.info(f"Сигнал по {symbol} отфильтрован по дистанции TP.")
                    return None
                
                return {
                    'symbol': symbol, 'pattern': pattern_found, 'direction': trade_type, 
                    'entry_price': entry_price, 'stop_loss': strategy_stop_loss, 'take_profit': take_profit
                }
            return None
        except Exception as e:
            logger.error(f"Ошибка при поиске сигнала для {symbol}: {e}", exc_info=True)
            return None

    async def _open_position(self, signal_params):
        symbol = signal_params['symbol']
        async with position_lock:
            if symbol in self.state.active_trades: return
            try:
                if symbol not in self.state.symbol_precisions:
                    logger.error(f"Не найдены данные о точности для {symbol}. Сделка отменена.")
                    return
                if symbol not in self.state.virtual_pair_balances:
                    self.state.virtual_pair_balances[symbol] = STRATEGY_PARAMETERS["VIRTUAL_BALANCE_PER_PAIR"]
                virtual_balance = self.state.virtual_pair_balances[symbol]
                if virtual_balance <= 0:
                    logger.warning(f"Невозможно открыть сделку по {symbol}: виртуальный баланс <= 0.")
                    return
                risk_percentage = STRATEGY_PARAMETERS["RISK_PERCENTAGE"]
                amount_to_risk = virtual_balance * risk_percentage
                entry_price = signal_params['entry_price']
                risk_per_unit = abs(entry_price - signal_params['stop_loss'])
                if risk_per_unit <= 0: return
                position_size = amount_to_risk / risk_per_unit
                notional_value = position_size * entry_price
                effective_leverage = notional_value / virtual_balance
                leverage_to_set = math.ceil(effective_leverage) if effective_leverage >= 1 else 1
                max_leverage = self.state.symbol_max_leverage.get(symbol, STRATEGY_PARAMETERS["LEVERAGE"])
                if leverage_to_set > max_leverage:
                     logger.warning(f"Сигнал по {symbol} пропущен: требуемое плечо ({leverage_to_set}x) выше макс. ({max_leverage}x).")
                     return
                precisions = self.state.symbol_precisions[symbol]
                position_size_rounded = round_step_size(position_size, precisions['step_size'])
                if position_size_rounded <= 0: return
                take_profit_rounded = round_step_size(signal_params['take_profit'], precisions['tick_size'])
                stop_loss_rounded = round_step_size(signal_params['stop_loss'], precisions['tick_size'])
                be_trigger_price = None
                if STRATEGY_PARAMETERS["ENABLE_BREAKEVEN_STOP"]:
                    be_trigger_percent = STRATEGY_PARAMETERS["BREAKEVEN_TRIGGER_PERCENT"]
                    if signal_params['direction'] == 'long':
                         be_trigger_price = entry_price + (take_profit_rounded - entry_price) * be_trigger_percent
                    else:
                         be_trigger_price = entry_price - (entry_price - take_profit_rounded) * be_trigger_percent
                
                await self.state.binance_client.futures_change_leverage(symbol=symbol, leverage=leverage_to_set)
                await self.state.binance_client.futures_create_order(
                    symbol=symbol, side="BUY" if signal_params['direction'] == 'long' else "SELL", 
                    type="MARKET", quantity=position_size_rounded
                )
                
                delay = STRATEGY_PARAMETERS["POST_ORDER_DELAY_SECONDS"]
                logger.info(f"Ордер по {symbol} отправлен. Ожидаю {delay} сек. для получения цены исполнения...")
                await asyncio.sleep(delay)
                
                recent_trades = await self.state.binance_client.futures_account_trades(symbol=symbol, limit=1)
                actual_entry_price = float(recent_trades[0]['price'])

                if actual_entry_price == 0:
                    logger.critical(f"КРИТИЧЕСКАЯ ОШИБКА: Не удалось получить цену входа для {symbol}!")
                    return

                self.state.active_trades[symbol] = {
                    'direction': signal_params['direction'], 'entry_price': actual_entry_price,
                    'stop_loss': stop_loss_rounded, 'take_profit': take_profit_rounded, 
                    'size': position_size_rounded, 
                    'entry_time': datetime.now(timezone.utc),
                    'pattern': signal_params['pattern'], 'be_trigger_price': be_trigger_price, 'is_breakeven': False
                }
                
                save_state_to_file(self.state)
                
                msg = (f"⚙️ Система [PA]: новый сигнал для {symbol}.\n"
                    f"Паттерн: {signal_params['pattern']}\n"
                    f"Тип: {'LONG' if signal_params['direction']=='long' else 'SHORT'}\n"
                    f"Цена входа: {actual_entry_price:.5f}\n"
                    f"Объем: {position_size_rounded} (Риск: ${amount_to_risk:.2f})\n"
                    f"SL/TP: {stop_loss_rounded} / {take_profit_rounded}\n"
                    f"Плечо: {leverage_to_set}x")
                logger.info(msg)
                await self.telegram_handler.send_notification_message(msg)

            except Exception as e:
                self.state.active_trades.pop(symbol, None)
                save_state_to_file(self.state)
                logger.error(f"❌ Ошибка при открытии позиции по {symbol}: {e}", exc_info=True)
                await self.telegram_handler.send_notification_message(f"❌ Ошибка при открытии позиции по {symbol}: {e}")

    async def _close_position(self, symbol, reason):
        trade_to_close = self.state.active_trades.pop(symbol, None)
        save_state_to_file(self.state)
        
        if not trade_to_close: return
        try:
            position_info = await self.state.binance_client.futures_position_information(symbol=symbol)
            position_amt = abs(float(position_info[0]['positionAmt'])) if position_info and position_info[0] else 0
            if position_amt > 0:
                await self.state.binance_client.futures_create_order(
                    symbol=symbol, side="SELL" if trade_to_close['direction'] == 'long' else "BUY", 
                    type="MARKET", quantity=position_amt)
            
            start_time = trade_to_close['entry_time']
            end_time = datetime.now(timezone.utc) + timedelta(minutes=1)
            start_ts = int(start_time.timestamp() * 1000)
            end_ts = int(end_time.timestamp() * 1000)

            income_history = []
            for i in range(5):
                await asyncio.sleep(5)
                income_history = await self.state.binance_client.futures_income_history(
                    symbol=symbol, startTime=start_ts, endTime=end_ts)
                if len(income_history) > 0:
                    break
            
            net_pnl = 0.0
            total_commission = 0.0
            total_funding = 0.0
            
            for item in income_history:
                income = float(item['income'])
                if item['incomeType'] == 'REALIZED_PNL':
                    net_pnl += income
                elif item['incomeType'] == 'COMMISSION':
                    total_commission += income
                elif item['incomeType'] == 'FUNDING_FEE':
                    total_funding += income
            
            total_net_result = net_pnl + total_commission + total_funding

            recent_trades = await self.state.binance_client.futures_account_trades(symbol=symbol, limit=1)
            exit_price = float(recent_trades[0]['price'])
            
            self.state.current_total_balance += total_net_result
            self.state.virtual_pair_balances[symbol] = self.state.virtual_pair_balances.get(symbol, STRATEGY_PARAMETERS["VIRTUAL_BALANCE_PER_PAIR"]) + total_net_result
            
            self._save_trade_to_excel({
                'ticker': symbol, 'pattern': trade_to_close.get('pattern', 'N/A'),
                'entry_time': trade_to_close['entry_time'], 
                'exit_time': datetime.now(timezone.utc), 
                'type': trade_to_close['direction'], 'entry_price': trade_to_close['entry_price'], 
                'exit_price': exit_price, 'reason': reason, 'profit_loss_usd': total_net_result, 
                'commission_usd': total_commission, 'funding_usd': total_funding,
                'virtual_balance_after': self.state.virtual_pair_balances[symbol], 
                'final_total_balance': self.state.current_total_balance
            })
            
            msg = (
                f"{'✅' if total_net_result >= 0 else '🔻'} Сигнал по {symbol} отработан.\nПричина: {reason}\n"
                f"Результат: {total_net_result:.2f} USDT\n"
                f"(в т.ч. комиссия: ${total_commission:.2f}, фандинг: ${total_funding:.2f})\n"
                f"Вирт. баланс пары: ${self.state.virtual_pair_balances[symbol]:.2f}\n"
                f"Общий баланс: ${self.state.current_total_balance:.2f}"
            )
            logger.info(msg)
            await self.telegram_handler.send_notification_message(msg)

        except Exception as e:
            logger.error(f"❌ Критическая ошибка в _close_position для {symbol}: {e}", exc_info=True)
            await self.telegram_handler.send_notification_message(f"❌ Ошибка при открытии позиции по {symbol}: {e}")

    def _save_trade_to_excel(self, trade_data):
        try:
            columns_order = [
                'ticker', 'pattern', 'entry_time', 'exit_time', 'type', 
                'profit_loss_usd', 'commission_usd', 'funding_usd', 'virtual_balance_after', 'final_total_balance', 
                'entry_price', 'exit_price', 'reason'
            ]
            new_trade_df = pd.DataFrame([trade_data]).reindex(columns=columns_order)
            if not os.path.exists(HISTORY_FILE):
                new_trade_df.to_excel(HISTORY_FILE, index=False)
            else:
                existing_df = pd.read_excel(HISTORY_FILE)
                pd.concat([existing_df, new_trade_df], ignore_index=True).to_excel(HISTORY_FILE, index=False)
        except Exception as e:
            logger.error(f"Не удалось сохранить данные в {HISTORY_FILE}: {e}")