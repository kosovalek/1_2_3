# Файл: binance_websocket.py
# ВЕРСИЯ С ЛОКАЛЬНЫМИ ФАЙЛАМИ И ЕЖЕНЕДЕЛЬНЫМ ПЕРЕСЧЕТОМ

import asyncio
import websockets
import json
import pandas as pd
from datetime import datetime, timedelta, timezone

from config import state, STRATEGY_PARAMETERS
from logging_config import logger
from data_loader import load_and_prepare_data_for_symbol

async def initialize_bot_data():
    """
    Загружает данные, инициализирует баланс, используя новый data_loader.
    """
    logger.info("Инициализация данных бота...")

    symbols_to_load = STRATEGY_PARAMETERS["TRADING_SYMBOLS"]
    if not symbols_to_load or symbols_to_load[0] in ('', 'ALL'):
        logger.info("Получаю список всех USDT фьючерсов с Binance...")
        try:
            exchange_info = await state.binance_client.futures_exchange_info()
            all_usdt_futures = [
                s['symbol'] for s in exchange_info['symbols']
                if s['contractType'] == 'PERPETUAL' and s['quoteAsset'] == 'USDT'
            ]
            excluded_pairs = STRATEGY_PARAMETERS["EXCLUDED_PAIRS"]
            symbols_to_load = [s for s in all_usdt_futures if s not in excluded_pairs]
            logger.info(f"Найдено {len(symbols_to_load)} пар. Исключено: {len(excluded_pairs)}.")
        except Exception as e:
            logger.critical(f"Не удалось получить список торговых пар: {e}", exc_info=True)
            return False
    else:
        logger.info(f"Использую список пар из .env файла: {', '.join(symbols_to_load)}")
    
    try:
        account_info = await state.binance_client.futures_account()
        total_balance = float(account_info.get('totalWalletBalance', 0))
        if total_balance <= 0: 
            logger.critical("Баланс кошелька 0 или меньше. Запуск невозможен.")
            return False
        
        state.current_total_balance = total_balance
        if state.initial_total_balance == 0.0:
            state.initial_total_balance = total_balance
            logger.info(f"Первый запуск: Начальный баланс установлен на ${total_balance:.2f}")
            
        msg = (f"✅ Баланс инициализирован. Текущий капитал: ${state.current_total_balance:.2f} (Начальный: ${state.initial_total_balance:.2f}). Отслеживаю: {len(symbols_to_load)} пар.")
        logger.info(msg)
        await state.telegram_handler.send_notification_message(msg)
    except Exception as e:
        logger.critical(f"Критическая ошибка при получении баланса: {e}", exc_info=True)
        return False

    exchange_info = await state.binance_client.futures_exchange_info()
    for symbol_info in exchange_info['symbols']:
        if symbol_info['symbol'] in symbols_to_load:
            try:
                state.symbol_precisions[symbol_info['symbol']] = {
                    "price_precision": symbol_info['pricePrecision'], 
                    "qty_precision": symbol_info['quantityPrecision'],
                    "tick_size": float([f['tickSize'] for f in symbol_info['filters'] if f['filterType'] == 'PRICE_FILTER'][0]),
                    "step_size": float([f['stepSize'] for f in symbol_info['filters'] if f['filterType'] == 'LOT_SIZE'][0])
                }
            except (KeyError, IndexError, TypeError) as e:
                 logger.error(f"Не удалось получить точность для {symbol_info['symbol']}: {e}")
            
    for symbol in symbols_to_load:
        try:
            leverage_data = await state.binance_client.futures_leverage_bracket(symbol=symbol)
            state.symbol_max_leverage[symbol] = int(leverage_data[0]['brackets'][0]['initialLeverage'])
        except Exception as e:
            logger.warning(f"Не удалось получить макс. плечо для {symbol}: {e}. Используется значение по умолчанию: {STRATEGY_PARAMETERS['LEVERAGE']}x.")
            state.symbol_max_leverage[symbol] = STRATEGY_PARAMETERS["LEVERAGE"]
    
    STRATEGY_PARAMETERS["TRADING_SYMBOLS"] = symbols_to_load
    
    logger.info(f"Начинаю загрузку данных для {len(symbols_to_load)} пар...")
    count = 0
    successful_symbols = []
    
    # --- УДАЛЕНО: CANDLES_TO_LOAD = 6000 ---
    
    for symbol in symbols_to_load:
        count += 1
        logger.info(f"Загружаю данные для {symbol} ({count}/{len(symbols_to_load)})...")
        
        # --- ИЗМЕНЕНИЕ: Вызываем функцию БЕЗ total_candles_to_load ---
        if await load_and_prepare_data_for_symbol(symbol):
            successful_symbols.append(symbol)
            
            # --- Логика кэширования свингов (остается БЕЗ ИЗМЕНЕНИЙ) ---
            try:
                from data_loader import find_swings
                
                df = state.candles_signal_tf.get(symbol)
                if df is not None and not df.empty:
                    initial_swings = find_swings(df, STRATEGY_PARAMETERS["SWING_LOOKBACK"])
                    state.swing_cache[symbol] = initial_swings
                    logger.info(f"Кэш свингов для {symbol} успешно создан ({len(initial_swings)} свингов).")
            except Exception as e:
                logger.error(f"Ошибка при создании кэша свингов для {symbol}: {e}")
            # --- КОНЕЦ БЛОКА КЭШИРОВАНИЯ ---
                
        await asyncio.sleep(0.1) 
    
    STRATEGY_PARAMETERS["TRADING_SYMBOLS"] = successful_symbols
    logger.info(f"Данные успешно загружены для {len(successful_symbols)} пар.")
    
    if not successful_symbols:
        logger.critical("Не удалось загрузить данные ни для одной пары. Остановка.")
        return False
        
    return True

def parse_interval_to_minutes(interval_str):
    """Преобразует строку интервала (15m, 1h, 4h) в минуты."""
    if 'm' in interval_str:
        return int(interval_str.replace('m', ''))
    elif 'h' in interval_str:
        return int(interval_str.replace('h', '')) * 60
    elif 'd' in interval_str:
        return int(interval_str.replace('d', '')) * 1440
    return 60

async def listen_to_binance_websockets(strategy_executor, restart_ws_event):
    """Основной цикл веб-сокета, который вызывает обработчик для всех сигналов."""
    while not state.shutdown_event.is_set():
        endpoint = "fstream.binance.com" if not state.binance_testnet else "stream.binancefuture.com"
        streams = ["!miniTicker@arr", "!markPrice@arr@1s"]
        url = f"wss://{endpoint}/stream?streams={'/'.join(streams)}"

        try:
            async with websockets.connect(url) as ws:
                logger.info(f"Подключен к веб-сокету. Отслеживаю: {len(STRATEGY_PARAMETERS['TRADING_SYMBOLS'])} пар.")
                if restart_ws_event.is_set(): restart_ws_event.clear()

                last_kline_check_ts = 0
                kline_interval_seconds = parse_interval_to_minutes(STRATEGY_PARAMETERS['SIGNAL_TIMEFRAME']) * 60
                
                while not state.shutdown_event.is_set() and not restart_ws_event.is_set():
                    try:
                        message = await asyncio.wait_for(ws.recv(), timeout=60)
                        payload = json.loads(message)
                        data = payload.get('data')
                        if not data: continue
                        
                        stream_name = payload.get('stream', '')
                        if 'miniTicker' in stream_name:
                            current_ts = int(data[0]['E'] / 1000)
                            if current_ts // kline_interval_seconds > last_kline_check_ts // kline_interval_seconds:
                                last_kline_check_ts = current_ts
                                logger.info(f"Новая {STRATEGY_PARAMETERS['SIGNAL_TIMEFRAME']} свеча. Запускаю обновление данных и поиск сигналов...")
                                
                                # --- ДОБАВЛЕНО: ЛОГИКА ЕЖЕНЕДЕЛЬНОГО ПЕРЕСЧЕТА ---
                                now = datetime.now(timezone.utc)
                                if state.last_full_recalc is None:
                                    state.last_full_recalc = now
                                    
                                if (now - state.last_full_recalc) >= timedelta(days=7):
                                    logger.info(f"Прошло > 7 дней. Запускаю еженедельный полный пересчет свингов...")
                                    asyncio.create_task(strategy_executor.perform_weekly_recalc_and_process_signals())
                                else:
                                    # Обычный запуск
                                    asyncio.create_task(strategy_executor.update_and_process_signals())
                                # --- КОНЕЦ ИЗМЕНЕНИЯ ---

                        elif 'markPrice' in stream_name:
                            if state.active_trades:
                                await strategy_executor.manage_active_positions(data)

                    except asyncio.TimeoutError: 
                        await ws.ping()
        except Exception as e:
            logger.error(f"Ошибка в цикле веб-сокета: {e}. Повторная попытка через 5 секунд.", exc_info=True)
            await asyncio.sleep(5)