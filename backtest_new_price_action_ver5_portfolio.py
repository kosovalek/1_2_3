import pandas as pd
import numpy as np
import os
import glob
from tqdm import tqdm
from datetime import datetime
from scipy.signal import find_peaks
import math # Импортируем math для округления вверх

# --- НАСТРОЙКИ СТРАТЕГИИ И БЕКТЕСТА ---
# -----------------------------------------------

# --- БЛОК УПРАВЛЕНИЯ РИСКОМ ---
RISK_PERCENTAGE = 0.1
MAX_LEVERAGE = 75 
MAX_TP_DISTANCE_PERCENT = 0.07 

# --- ПАРАМЕТРЫ ПОРТФЕЛЬНОГО УПРАВЛЕНИЯ ---
ENABLE_PORTFOLIO_REBALANCE = True 
REFILL_THRESHOLD = 3.0  
REFILL_AMOUNT = 7.0       

# --- ПАРАМЕТРЫ ДИНАМИЧЕСКОГО УПРАВЛЕНИЯ СДЕЛКОЙ ---
ENABLE_BREAKEVEN_STOP = True
BREAKEVEN_TRIGGER_PERCENT = 0.80 # Перевод в б/у на 80% пути к TP

# --- ПАРАМЕТРЫ ФАНДИНГА ---
ENABLE_FUNDING_FEES = True
# Средняя ставка фандинга в час (отрицательная = платим, положительная = получаем)
AVG_HOURLY_FUNDING_RATE = -0.00001 


# --- БЛОК ВЫБОРА ТИКЕРОВ И ТАЙМФРЕЙМОВ ---
# TICKERS_TO_TEST = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT", "ADAUSDT", "1000SHIBUSDT", "AVAXUSDT", "DOTUSDT", "TRXUSDT", "LINKUSDT", "MATICUSDT", "BCHUSDT", "LTCUSDT", "NEARUSDT", "ETCUSDT", "XLMUSDT", "XMRUSDT", "ATOMUSDT", "FILUSDT", "HBARUSDT", "ICPUSDT", "KASUSDT", "LDOUSDT", "IMXUSDT", "VETUSDT", "MKRUSDT", "GRTUSDT", "RNDRUSDT", "THETAUSDT", "ALGOUSDT", "FTMUSDT", "EGLDUSDT", "SANDUSDT", "AXSUSDT", "MANAUSDT", "XTZUSDT", "EOSUSDT", "SNXUSDT", "CHZUSDT", "NEOUSDT", "QNTUSDT", "ASTRUSDT", "ENJUSDT", "GALAUSDT", "KAVAUSDT", "CAKEUSDT", "FLOWUSDT", "FXSUSDT", "CRVUSDT", "ZILUSDT", "MINAUSDT", "1000LUNCUSDT", "WLDUSDT", "SUIUSDT", "1000PEPEUSDT", "CFXUSDT", "RUNEUSDT", "DYDXUSDT", "COMPUSDT", "WAVESUSDT", "KSMUSDT", "ARBUSDT", "GMTUSDT", "JASMYUSDT", "1000FLOKIUSDT", "ROSEUSDT", "ZECUSDT", "IOTXUSDT", "ONEUSDT", "ANKRUSDT", "CVXUSDT", "HOTUSDT", "SUSHIUSDT", "KLAYUSDT", "LRCUSDT", "DASHUSDT", "CELOUSDT", "GMXUSDT", "WOOUSDT", "ENSUSDT", "MASKUSDT", "BANDUSDT", "AUDIOUSDT", "SKLUSDT", "STORJUSDT", "TRBUSDT"]
# TICKERS_TO_TEST = ['ICPUSDT']
# TICKERS_TO_TEST = ['AVAXUSDT','CHZUSDT','EGLDUSDT','SNXUSDT','THETAUSDT','GRTUSDT','HBARUSDT','ICPUSDT','MKRUSDT','VETUSDT']
TICKERS_TO_TEST = ['SUSHIUSDT','CRVUSDT','EGLDUSDT','SNXUSDT','THETAUSDT','CELOUSDT','HOTUSDT','ZECUSDT','SKLUSDT','KSMUSDT','WAVESUSDT']
TIMEFRAME = '60T'
EXECUTION_TIMEFRAME = '1m'

# --- ИЗМЕНЕНИЕ 1: ДАТА НАЧАЛА БЕКТЕСТА ---
# Установите 'YYYY-MM-DD' для фильтрации или None для теста с самого начала
START_BACKTEST_DATE = '2022-01-01' 
# ---

# --- ФИЛЬТР ЛИКВИДНОСТИ ---
MIN_AVG_DAILY_USD_VOLUME = 10_000_000 

# --- БЛОК ПАРАМЕТРОВ PRICE ACTION ---
SWING_LOOKBACK = 5 
PRICE_TOLERANCE_PERCENT = 0.005 

# --- ОБЩИЕ ПАРАМЕТРЫ ---
MAX_TRADE_DURATION_CANDLES = 120
INITIAL_BALANCE_PER_PAIR = 10.0
SL_LOOKBACK_CANDLES = 3
ATR_PERIOD = 3
RISK_REWARD_RATIO = 3
COMMISSION_RATE = 0.0004
DATA_FOLDER = 'futures_data_parquet'

# --- ОПТИМИЗАЦИЯ СКОРОСТИ ---
SWING_RECALC_PERIOD = 1000 

# --- ФИЛЬТР ПО ОБЪЕМУ ---
USE_VOLUME_FILTER = True 
VOLUME_MA_PERIOD = 20    
VOLUME_CONFIRMATION_FACTOR = 1.5 

# --- ФУНКЦИИ РАСЧЕТА ИНДИКАТОРОВ ---
def calculate_atr(df, length):
    high_low = df['high'] - df['low']
    high_close = np.abs(df['high'] - df['close'].shift())
    low_close = np.abs(df['low'] - df['close'].shift())
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    return tr.ewm(alpha=1/length, adjust=False).mean()

# --- ФУНКЦИИ ДЛЯ PRICE ACTION ---
def find_swings(df, n):
    swings = []
    prominence_multiplier = 0.5
    high_prominence = df['high'].std() * prominence_multiplier if df['high'].std() > 0 else 0.001
    low_prominence = df['low'].std() * prominence_multiplier if df['low'].std() > 0 else 0.001

    high_peaks_indices, _ = find_peaks(df['high'], prominence=high_prominence, distance=n)
    low_peaks_indices, _ = find_peaks(-df['low'], prominence=low_prominence, distance=n)

    for i in high_peaks_indices:
        swings.append({'index': df.index[i], 'price': df.iloc[i]['high'], 'type': 'high'})
    for i in low_peaks_indices:
        swings.append({'index': df.index[i], 'price': df.iloc[i]['low'], 'type': 'low'})

    if not swings:
        return pd.DataFrame(columns=['index', 'price', 'type']).set_index('index')

    swings_df = pd.DataFrame(swings).set_index('index').sort_index()
    swings_df = swings_df[~swings_df.index.duplicated(keep='last')]
    swings_df = swings_df[swings_df['type'] != swings_df['type'].shift(1)]
    return swings_df

# --- ДЕТЕКТОРЫ ПАТТЕРНОВ ---
def detect_123_pattern(swings, df, current_candle_index, **kwargs):
    """
    Детектор паттерна 1-2-3.
    swings: DataFrame свингов, рассчитанный на данных ДО current_candle_index.
    df: Полный DataFrame.
    current_candle_index: Индекс текущей свечи, чью цену 'close' мы проверяем.
    """
    if len(swings) < 3: return None, None
    s1, s2, s3 = swings.iloc[-1], swings.iloc[-2], swings.iloc[-3]
    
    # Цена закрытия текущей свечи, которая проверяется на пробой
    current_price = df.at[current_candle_index, 'close'] 
    
    if s3['type'] == 'low' and s2['type'] == 'high' and s1['type'] == 'low':
        if s1['price'] > s3['price'] and current_price > s2['price']: return "Bullish 1-2-3", "LONG"
    if s3['type'] == 'high' and s2['type'] == 'low' and s1['type'] == 'high':
        if s1['price'] < s3['price'] and current_price < s2['price']: return "Bearish 1-2-3", "SHORT"
    return None, None

pa_detectors = [
    detect_123_pattern, 
]

# --- ЛОГИКА ПОРТФЕЛЬНОГО БЕКТЕСТА ---
def run_backtest():
    all_trades = []
    
    base_path = os.path.join(DATA_FOLDER, f'*_{EXECUTION_TIMEFRAME}.parquet')
    all_files = glob.glob(base_path)
    if not all_files: print(f"Файлы не найдены по пути: {base_path}"); return

    print("\n--- Фильтрация тикеров по ликвидности ---")
    liquid_files = []
    candidate_files = [f for f in all_files if any(ticker in f for ticker in TICKERS_TO_TEST)] if TICKERS_TO_TEST else all_files
    
    for file in tqdm(candidate_files, desc="Анализ ликвидности"):
        pair_name = os.path.basename(file).split('_')[0]
        try:
            temp_df = pd.read_parquet(file)
            temp_df['timestamp'] = pd.to_datetime(temp_df['Time'])
            temp_df['usd_volume'] = temp_df['close'] * temp_df['volume']
            avg_daily_volume = temp_df.set_index('timestamp')['usd_volume'].resample('D').sum().mean()
            
            if avg_daily_volume >= MIN_AVG_DAILY_USD_VOLUME:
                liquid_files.append((pair_name, file))
                print(f"[✓] {pair_name} включен (Avg Daily Volume: ${avg_daily_volume:,.0f})")
            else:
                print(f"[✗] {pair_name} исключен (Avg Daily Volume: ${avg_daily_volume:,.0f})")
        except Exception as e:
            print(f"Ошибка при обработке файла {file}: {e}")

    if not liquid_files: 
        print("\nНе найдено достаточно ликвидных тикеров для теста.")
        return

    print(f"\nПодготовка данных для портфельного бектеста...")
    dfs = {}
    dfs_exec = {}
    all_timestamps = set()

    for pair_name, file_path in liquid_files:
        df_exec = pd.read_parquet(file_path)
        df_exec['timestamp'] = pd.to_datetime(df_exec['Time'])
        df_exec.set_index('timestamp', inplace=True, drop=False)
        dfs_exec[pair_name] = df_exec

        ohlc_dict = {'open': 'first', 'high': 'max', 'low': 'min', 'close': 'last', 'volume': 'sum'}
        df = df_exec.resample(TIMEFRAME).agg(ohlc_dict).dropna()
        df[f'ATR_{ATR_PERIOD}'] = calculate_atr(df, ATR_PERIOD)
        if USE_VOLUME_FILTER:
            df['volume_ma'] = df['volume'].rolling(window=VOLUME_MA_PERIOD).mean()
        df.reset_index(inplace=True)
        dfs[pair_name] = df
        all_timestamps.update(df['timestamp'])

    master_timeline = sorted(list(all_timestamps))
    
    # --- ИЗМЕНЕНИЕ 2: ФИЛЬТРАЦИЯ ДАТЫ НАЧАЛА БЕКТЕСТА ---
    if START_BACKTEST_DATE:
        start_date = pd.to_datetime(START_BACKTEST_DATE)
        # Оставляем только те таймстемпы, которые больше или равны стартовой дате
        master_timeline = [ts for ts in master_timeline if ts >= start_date]
        print(f"\n[!] ВНИМАНИЕ: Бектест будет запущен с {START_BACKTEST_DATE}.")
    # ---
    
    pair_names = [p[0] for p in liquid_files]
    balances = {pair: INITIAL_BALANCE_PER_PAIR for pair in pair_names}
    max_balances = {pair: INITIAL_BALANCE_PER_PAIR for pair in pair_names}
    min_balances = {pair: INITIAL_BALANCE_PER_PAIR for pair in pair_names}
    in_trade = {pair: False for pair in pair_names}
    open_trades = {}
    refill_log = {} 
    
    portfolio_equity_curve = []
    max_concurrent_trades = 0 
    
    print(f"\nНачинается Price Action бектест для {len(pair_names)} тикеров (Таймфрейм: {TIMEFRAME}).")

    # Основной цикл по времени
    for timestamp in tqdm(master_timeline, desc="Общий прогресс"):
        # 1. Обработка закрытия открытых сделок
        for trade_id, trade_info in list(open_trades.items()):
            if timestamp >= trade_info['exit_time']:
                pair_name = trade_info['Pair']
                
                gross_pnl = (trade_info['Exit Price'] - trade_info['Entry Price']) * trade_info['position_size_asset'] if trade_info['Type'] == 'LONG' else (trade_info['Entry Price'] - trade_info['Exit Price']) * trade_info['position_size_asset']
                commissions = (trade_info['Notional Value USD'] * COMMISSION_RATE) + ((trade_info['position_size_asset'] * trade_info['Exit Price']) * COMMISSION_RATE)
                net_pnl = gross_pnl - commissions

                if ENABLE_FUNDING_FEES:
                    duration_hours = (trade_info['exit_time'] - trade_info['Entry Time']).total_seconds() / 3600
                    funding_fees = trade_info['Notional Value USD'] * AVG_HOURLY_FUNDING_RATE * duration_hours
                    net_pnl -= funding_fees
                
                balances[pair_name] += net_pnl
                
                max_balances[pair_name] = max(max_balances[pair_name], balances[pair_name])
                min_balances[pair_name] = min(min_balances[pair_name], balances[pair_name])
                
                total_portfolio_balance = sum(balances.values())
                portfolio_equity_curve.append({'Timestamp': trade_info['exit_time'], 'TotalPortfolioBalance': total_portfolio_balance})


                print(f"\n[{trade_info['exit_time']}] --- СДЕЛКА ({pair_name}) ЗАКРЫТА ---")
                print(f"Паттерн: {trade_info['Pattern']}, Результат: {trade_info['Result']}, PnL: ${net_pnl:.2f}, Баланс {pair_name}: ${balances[pair_name]:.2f}")
                
                trade_info['Net PnL'] = net_pnl
                trade_info['Final Balance'] = balances[pair_name]
                trade_info['Total Portfolio Balance'] = total_portfolio_balance
                all_trades.append(trade_info)
                
                del open_trades[trade_id]
                in_trade[pair_name] = False

        # 2. Логика ребалансировки (если включена)
        if ENABLE_PORTFOLIO_REBALANCE:
            for pair_to_check, balance in list(balances.items()):
                if balance < REFILL_THRESHOLD:
                    donor_pair = max((p for p in balances if p != pair_to_check), key=balances.get, default=None)
                    if donor_pair and balances[donor_pair] > (INITIAL_BALANCE_PER_PAIR + REFILL_AMOUNT):
                        amount_to_transfer = REFILL_AMOUNT
                        balances[donor_pair] -= amount_to_transfer
                        balances[pair_to_check] += amount_to_transfer
                        
                        refill_log[pair_to_check] = donor_pair

                        print(f"--- ПЕРЕЛИВ КАПИТАЛА ---")
                        print(f"${amount_to_transfer:.2f} из {donor_pair} -> {pair_to_check}.")
                        print(f"Новый баланс {pair_to_check}: ${balances[pair_to_check]:.2f}, {donor_pair}: ${balances[donor_pair]:.2f}")

        # 3. Поиск новых сигналов
        for pair_name in pair_names:
            if in_trade[pair_name] or balances[pair_name] <= 0:
                continue

            df = dfs[pair_name]
            current_candle_rows = df[df['timestamp'] == timestamp]
            if current_candle_rows.empty:
                continue
            
            # --- ИЗМЕНЕНИЕ 3: ИСПРАВЛЕНИЕ "ЗАГЛЯДЫВАНИЯ В БУДУЩЕЕ" ---
            
            i = current_candle_rows.index[0]
            
            # 1. Ищем свинги на ИСТОРИИ (все, КРОМЕ текущей свечи 'i')
            # Это соответствует `df.iloc[:-1]` в логике бота
            history_df = df.iloc[:i].set_index('timestamp') 
            
            # 2. Проверяем, что история не пустая (для самых первых свечей)
            if history_df.empty:
                 continue
            
            # 3. Рассчитываем свинги ТОЛЬКО по прошлым данным
            relevant_swings = find_swings(history_df, SWING_LOOKBACK)

            pattern_found, trade_type = None, None
            for detector in pa_detectors:
                # 4. Детектор (detect_123_pattern) использует `swings` из прошлого,
                #    а `current_candle_index=i` используется для получения 
                #    `current_price = df.at[i, 'close']`, что корректно.
                pattern_found, trade_type = detector(swings=relevant_swings, df=df, current_candle_index=i)
                if pattern_found:
                    break
            
            # --- КОНЕЦ ИСПРАВЛЕНИЯ ---

            if pattern_found:
                 if USE_VOLUME_FILTER and (pd.isna(df.at[i, 'volume_ma']) or df.at[i, 'volume'] < (df.at[i, 'volume_ma'] * VOLUME_CONFIRMATION_FACTOR)): continue
                 
                 entry_price = df.at[i, 'close']
                 atr_value = df.at[i, f'ATR_{ATR_PERIOD}']
                 lookback_slice = df.iloc[max(0, i - SL_LOOKBACK_CANDLES) : i]
                 
                 # Убедимся, что lookback_slice не пустой
                 if lookback_slice.empty: 
                     continue

                 strategy_stop_loss = (lookback_slice['low'].min() - atr_value) if trade_type == 'LONG' else (lookback_slice['high'].max() + atr_value)
                 risk_per_unit = abs(entry_price - strategy_stop_loss)
                 if risk_per_unit <= 1e-9: continue
                 
                 take_profit = entry_price + (risk_per_unit * RISK_REWARD_RATIO) if trade_type == 'LONG' else entry_price - (risk_per_unit * RISK_REWARD_RATIO)
                 if abs(take_profit - entry_price) / entry_price > MAX_TP_DISTANCE_PERCENT: continue

                 amount_to_risk = balances[pair_name] * RISK_PERCENTAGE
                 position_size_asset = amount_to_risk / risk_per_unit
                 notional_value = position_size_asset * entry_price
                 effective_leverage = notional_value / balances[pair_name]
                 leverage_to_set = math.ceil(effective_leverage) if effective_leverage >=1 else 1
                 if leverage_to_set > MAX_LEVERAGE: continue
                 
                 margin_required = notional_value / leverage_to_set
                 if margin_required > balances[pair_name]: continue

                 df_exec = dfs_exec[pair_name]
                 exec_slice = df_exec[df_exec['timestamp'] > timestamp]
                 max_hold_timestamp = timestamp + pd.Timedelta(minutes=int(TIMEFRAME.replace('T',''))) * MAX_TRADE_DURATION_CANDLES

                 be_stop_loss = entry_price
                 be_trigger_price = entry_price + (take_profit - entry_price) * BREAKEVEN_TRIGGER_PERCENT if trade_type == 'LONG' else entry_price - (entry_price - take_profit) * BREAKEVEN_TRIGGER_PERCENT
                 
                 exit_p, exit_time, res = 0, None, None

                 sl_hits_orig = exec_slice[exec_slice['low'] <= strategy_stop_loss] if trade_type == 'LONG' else exec_slice[exec_slice['high'] >= strategy_stop_loss]
                 tp_hits = exec_slice[exec_slice['high'] >= take_profit] if trade_type == 'LONG' else exec_slice[exec_slice['low'] <= take_profit]
                 be_hits = exec_slice[exec_slice['high'] >= be_trigger_price] if trade_type == 'LONG' else exec_slice[exec_slice['low'] <= be_trigger_price]
                 
                 sl_hit_time_orig = sl_hits_orig['timestamp'].min() if not sl_hits_orig.empty else pd.NaT
                 tp_hit_time = tp_hits['timestamp'].min() if not tp_hits.empty else pd.NaT
                 be_hit_time = be_hits['timestamp'].min() if not be_hits.empty else pd.NaT

                 first_event_time = min(t for t in [sl_hit_time_orig, tp_hit_time, be_hit_time] if pd.notna(t)) if any(pd.notna(t) for t in [sl_hit_time_orig, tp_hit_time, be_hit_time]) else pd.NaT

                 if pd.isna(first_event_time) or first_event_time > max_hold_timestamp:
                    timeout_slice = exec_slice[exec_slice['timestamp'] >= max_hold_timestamp]
                    if not timeout_slice.empty: res, exit_p, exit_time = 'Timeout', timeout_slice.iloc[0]['close'], timeout_slice.iloc[0]['timestamp']
                    else: res, exit_p, exit_time = 'End of History', df_exec.iloc[-1]['close'], df_exec.iloc[-1]['timestamp']
                 
                 elif first_event_time == sl_hit_time_orig:
                     res, exit_p, exit_time = 'SL', strategy_stop_loss, sl_hit_time_orig
                 elif first_event_time == tp_hit_time:
                     res, exit_p, exit_time = 'TP', take_profit, tp_hit_time
                 elif first_event_time == be_hit_time and ENABLE_BREAKEVEN_STOP:
                     slice_after_be = exec_slice[exec_slice['timestamp'] >= be_hit_time]
                     sl_hits_be = slice_after_be[slice_after_be['low'] <= be_stop_loss] if trade_type == 'LONG' else slice_after_be[slice_after_be['high'] >= be_stop_loss]
                     tp_hits_after_be = slice_after_be[slice_after_be['high'] >= take_profit] if trade_type == 'LONG' else slice_after_be[slice_after_be['low'] <= take_profit]
                     
                     sl_hit_time_be = sl_hits_be['timestamp'].min() if not sl_hits_be.empty else pd.NaT
                     tp_hit_time_after_be = tp_hits_after_be['timestamp'].min() if not tp_hits_after_be.empty else pd.NaT

                     final_exit_time = min(t for t in [sl_hit_time_be, tp_hit_time_after_be] if pd.notna(t)) if any(pd.notna(t) for t in [sl_hit_time_be, tp_hit_time_after_be]) else pd.NaT

                     if pd.isna(final_exit_time) or final_exit_time > max_hold_timestamp:
                        timeout_slice = exec_slice[exec_slice['timestamp'] >= max_hold_timestamp]
                        if not timeout_slice.empty: res, exit_p, exit_time = 'Timeout', timeout_slice.iloc[0]['close'], timeout_slice.iloc[0]['timestamp']
                        else: res, exit_p, exit_time = 'End of History', df_exec.iloc[-1]['close'], df_exec.iloc[-1]['timestamp']
                     elif final_exit_time == sl_hit_time_be:
                         res, exit_p, exit_time = 'BE', be_stop_loss, sl_hit_time_be
                     else:
                         res, exit_p, exit_time = 'TP', take_profit, tp_hit_time_after_be
                 else: 
                      res, exit_p, exit_time = 'TP', take_profit, tp_hit_time
                 
                 refilled_from = refill_log.pop(pair_name, None)

                 trade_id = f"{pair_name}_{timestamp}"
                 in_trade[pair_name] = True
                 open_trades[trade_id] = {
                    'Pair': pair_name, 'Pattern': pattern_found, 'Type': trade_type,
                    'Entry Time': timestamp, 'Entry Price': entry_price, 
                    'Stop Loss': strategy_stop_loss, 'Take Profit': take_profit,
                    'Initial Balance': balances[pair_name], 'Notional Value USD': notional_value,
                    'Leverage Used': f"{leverage_to_set}x",
                    'position_size_asset': position_size_asset,
                    'exit_time': exit_time, 'Exit Price': exit_p, 'Result': res,
                    'Refilled From': refilled_from 
                 }
                 print(f"\n[{timestamp}] --- СДЕЛКА ({pair_name}) НАЙДЕНА ---")
                 print(f"Паттерн: {pattern_found} ({trade_type}), Цена входа: {entry_price:.4f}, SL: {strategy_stop_loss:.4f}, TP: {take_profit:.4f}, Leverage: {leverage_to_set}x")
        
        # 4. Обновляем счетчик макс. одновременных сделок
        max_concurrent_trades = max(max_concurrent_trades, len(open_trades))
    
    # 5. Генерация отчета
    if not all_trades: 
        print("\nБектест завершен. Сделок не было совершено (возможно, из-за фильтра даты).")
        return

    results_df = pd.DataFrame(all_trades)
    
    column_order = [
        'Entry Time', 'Exit Time', 'Pair', 'Pattern', 'Type', 'Result',
        'Entry Price', 'Exit Price', 'Stop Loss', 'Take Profit',
        'SL Distance %', 'TP Distance %', 'Leverage Used',
        'Net PnL', 'Initial Balance', 'Final Balance', 'Total Portfolio Balance',
        'Notional Value USD', 'Gross PnL', 'Refilled From'
    ]
    final_columns = [col for col in column_order if col in results_df.columns]
    results_df = results_df[final_columns]
    
    results_df['SL Distance %'] = (abs(results_df['Entry Price'] - results_df['Stop Loss']) / results_df['Entry Price']) * 100
    results_df['TP Distance %'] = (abs(results_df['Take Profit'] - results_df['Entry Price']) / results_df['Entry Price']) * 100
    timestamp = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
    output_filename = f'backtest_results_Portfolio_{timestamp}.xlsx'
    
    equity_curve_df = pd.DataFrame(portfolio_equity_curve)
    with pd.ExcelWriter(output_filename) as writer:
        results_df.to_excel(writer, sheet_name='Trades', index=False)
        equity_curve_df.to_excel(writer, sheet_name='EquityCurve', index=False)
    
    print(f"\nБектест завершен. Результаты сохранены в файл: {output_filename}")

    total_trades = len(results_df)
    winning_trades = len(results_df[results_df['Net PnL'] > 0])
    overall_winrate = (winning_trades / total_trades) * 100 if total_trades > 0 else 0
    
    total_initial_balance = len(pair_names) * INITIAL_BALANCE_PER_PAIR
    
    # Итоговый баланс считаем из словаря, так как он актуален, даже если нет сделок в периоде
    total_final_balance = sum(balances.values()) 
    
    # А PnL считаем на основе данных *за период*
    total_pnl = results_df['Net PnL'].sum()
    
    # Если START_BACKTEST_DATE установлен, начальный баланс для PnL должен быть другим,
    # но для простоты оставим PnL только по сделкам за период.
    # Если нужен PnL от START_BACKTEST_DATE, логику нужно усложнять.
    # Пока считаем PnL = "Сумма PnL всех сделок"
    
    gross_profit = results_df[results_df['Net PnL'] > 0]['Net PnL'].sum()
    gross_loss = abs(results_df[results_df['Net PnL'] < 0]['Net PnL'].sum())
    profit_factor = gross_profit / gross_loss if gross_loss > 0 else float('inf')
    
    print("\n--- ОБЩАЯ СТАТИСТИКА ПОРТФЕЛЯ (ЗА ВЫБРАННЫЙ ПЕРИОД) ---")
    print(f"Период: с {START_BACKTEST_DATE if START_BACKTEST_DATE else 'Начала'} по {master_timeline[-1] if master_timeline else 'N/A'}")
    print(f"Всего сделок: {total_trades}")
    print(f"Прибыльных сделок: {winning_trades}")
    print(f"Общий винрейт: {overall_winrate:.2f}%")
    print(f"Суммарный чистый PnL (по сделкам): ${total_pnl:.2f}")
    print(f"Профит-фактор: {profit_factor:.2f}")
    
    if not equity_curve_df.empty:
        equity_curve = equity_curve_df['TotalPortfolioBalance']
        peak = equity_curve.expanding(min_periods=1).max()
        drawdown = (equity_curve - peak) / peak
        max_drawdown = abs(drawdown.min())
        print(f"Максимальная просадка портфеля (по сделкам): {max_drawdown:.2%}")

    print(f"Макс. кол-во одновременных сделок: {max_concurrent_trades}")
    
    print("\n--- ИТОГОВЫЙ БАЛАНС ПО ТИКЕРАМ (НА КОНЕЦ ТЕСТА) ---")
    print(f"Начальный капитал (общий): ${total_initial_balance:.2f}")
    print(f"Итоговый капитал (общий): ${total_final_balance:.2f}")
    for pair, final_balance in balances.items():
        print(f"{pair}: ${final_balance:.2f}")

    print("\n--- СТАТИСТИКА ПО КАЖДОМУ СЕТАПУ (ЗА ПЕРИОД) ---")
    if not results_df.empty:
        pattern_stats = results_df.groupby('Pattern').agg(total_trades=('Pattern', 'count'), net_pnl=('Net PnL', 'sum')).copy()
        win_counts = results_df[results_df['Net PnL'] > 0].groupby('Pattern').size().rename('winning_trades')
        pattern_stats = pattern_stats.join(win_counts).fillna(0)
        pattern_stats['winning_trades'] = pattern_stats['winning_trades'].astype(int)
        pattern_stats['win_rate_%'] = (pattern_stats['winning_trades'] / pattern_stats['total_trades']) * 100
        pattern_stats['avg_pnl'] = pattern_stats['net_pnl'] / pattern_stats['total_trades']
        pattern_stats.sort_values(by='net_pnl', ascending=False, inplace=True)
        print(pattern_stats.to_string(formatters={'win_rate_%': '{:.2f}%'.format, 'net_pnl': '${:,.2f}'.format, 'avg_pnl': '${:,.2f}'.format}))

if __name__ == '__main__':
    run_backtest()