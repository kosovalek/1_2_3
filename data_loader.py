# --- Файл: data_loader.py ---
# ВЕРСИЯ С ПОДДЕРЖКОЙ ЛОКАЛЬНЫХ PARQUET-ФАЙЛОВ И "ДОКАЧКИ"

import pandas as pd
import numpy as np
from config import state, STRATEGY_PARAMETERS, DATA_DIR
from logging_config import logger
from scipy.signal import find_peaks
import asyncio
import os

# --- Функции индикаторов (без изменений) ---

def calculate_atr(df, length):
    """Расчитывает ATR."""
    high_low = df['high'] - df['low']
    # --- ИСПРАВЛЕНО: df_signal заменен на df ---
    high_close = np.abs(df['high'] - df['close'].shift())
    # --- ИСПРАВЛЕНО: df_signal заменен на df ---
    low_close = np.abs(df['low'] - df['close'].shift())
    tr = pd.concat([high_low, high_close, low_close], axis=1).max(axis=1)
    return tr.ewm(alpha=1/length, adjust=False).mean()

def find_swings(df, n):
    """Находит точки свингов (локальные максимумы и минимумы)."""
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

# --- Вспомогательные функции ---

def _klines_to_df(klines: list) -> pd.DataFrame:
    """Преобразует список klines от Binance в DataFrame."""
    df = pd.DataFrame(klines, columns=['Time', 'open', 'high', 'low', 'close', 'volume', 'close_time', 'qav', 'num_trades', 'tbbav', 'tbqav', 'ignore'])
    df['Time'] = pd.to_datetime(df['Time'], unit='ms')
    df.set_index('Time', inplace=True)
    df.sort_index(inplace=True)
    for col in ['open', 'high', 'low', 'close', 'volume']:
        df[col] = pd.to_numeric(df[col])
    # Удаляем дубликаты на всякий случай
    df = df[~df.index.duplicated(keep='first')]
    return df

async def _fetch_klines_paginated(symbol: str, startTime: int = None, total_candles_to_load: int = 6000) -> list:
    """
    Скачивает свечи с пагинацией.
    Если startTime задан: скачивает ВСЕ свечи с startTime до сейчас.
    Если startTime НЕ задан: скачивает `total_candles_to_load` последних свечей.
    """
    all_klines = []
    max_limit_per_request = 1500
    
    if startTime:
        # Режим "докачки"
        logger.debug(f"[{symbol}] Режим 'докачки'. Скачиваю все с {startTime}...")
        while True:
            klines = await state.binance_client.futures_klines(
                symbol=symbol,
                interval=STRATEGY_PARAMETERS["SIGNAL_TIMEFRAME"],
                limit=max_limit_per_request,
                startTime=startTime
            )
            if not klines:
                break # Свечей больше нет
            
            all_klines.extend(klines)
            startTime = klines[-1][0] + 1 # +1 миллисекунда, чтобы не скачать ту же свечу
            await asyncio.sleep(0.1)
    
    else:
        # Режим "первоначальной загрузки" (для новых файлов)
        logger.debug(f"[{symbol}] Режим 'первоначальной загрузки'. Скачиваю {total_candles_to_load} свечей...")
        num_requests = (total_candles_to_load + max_limit_per_request - 1) // max_limit_per_request
        end_time_ms = None
        
        for _ in range(num_requests):
            request_params = {
                'symbol': symbol,
                'interval': STRATEGY_PARAMETERS["SIGNAL_TIMEFRAME"],
                'limit': max_limit_per_request
            }
            if end_time_ms:
                request_params['endTime'] = end_time_ms

            klines = await state.binance_client.futures_klines(**request_params)
            if not klines:
                break 
            
            all_klines = klines + all_klines
            end_time_ms = klines[0][0] - 1
            await asyncio.sleep(0.1)

    return all_klines


# --- Главная функция загрузки данных ---

async def load_and_prepare_data_for_symbol(symbol: str):
    """
    Главная функция загрузки данных.
    1. Ищет локальный Parquet-файл.
    2. Если найден: загружает его и "докачивает" недостающие свечи.
    3. Если не найден: скачивает 6000 свечей и создает файл.
    4. Рассчитывает индикаторы и сохраняет в state.
    """
    
    os.makedirs(DATA_DIR, exist_ok=True)
    tf = STRATEGY_PARAMETERS["SIGNAL_TIMEFRAME"]
    file_path = os.path.join(DATA_DIR, f"{symbol}_{tf}.parquet")
    
    df_signal = None
    
    try:
        if os.path.exists(file_path):
            logger.info(f"[{symbol}] Найден локальный файл. Загружаю...")
            df_signal = pd.read_parquet(file_path)
            
            if df_signal.empty:
                logger.warning(f"[{symbol}] Локальный файл пуст. Скачиваю заново.")
                klines_initial = await _fetch_klines_paginated(symbol, total_candles_to_load=6000)
                df_signal = _klines_to_df(klines_initial)
            else:
                last_time_ms = int(df_signal.index[-1].timestamp() * 1000) + 1
                logger.info(f"[{symbol}] Файл загружен. 'Докачиваю' свечи с {pd.to_datetime(last_time_ms, unit='ms')}...")
                
                klines_to_add = await _fetch_klines_paginated(symbol, startTime=last_time_ms)
                
                if klines_to_add:
                    logger.info(f"[{symbol}] Скачано {len(klines_to_add)} новых свечей.")
                    df_new = _klines_to_df(klines_to_add)
                    df_signal = pd.concat([df_signal, df_new])
                    # Очистка на случай, если API вернул дубликаты
                    df_signal = df_signal[~df_signal.index.duplicated(keep='first')]
                else:
                    logger.info(f"[{symbol}] Новых свечей нет. Данные актуальны.")

        else:
            logger.warning(f"[{symbol}] Локальный файл не найден по пути {file_path}. Скачиваю 6000 свечей...")
            klines_initial = await _fetch_klines_paginated(symbol, total_candles_to_load=6000)
            if not klines_initial:
                logger.error(f"[{symbol}] Не удалось скачать первоначальные свечи.")
                return False
            df_signal = _klines_to_df(klines_initial)

        # Сохраняем (или перезаписываем) файл
        df_signal.to_parquet(file_path)

        # --- Предварительный расчет индикаторов ---
        logger.debug(f"[{symbol}] Предварительный расчет индикаторов...")
        df_signal[f'ATR_{STRATEGY_PARAMETERS["ATR_PERIOD"]}'] = calculate_atr(df_signal, STRATEGY_PARAMETERS["ATR_PERIOD"])
        if STRATEGY_PARAMETERS["USE_VOLUME_FILTER"]:
            df_signal['volume_ma'] = df_signal['volume'].rolling(window=STRATEGY_PARAMETERS["VOLUME_MA_PERIOD"]).mean()
        
        state.candles_signal_tf[symbol] = df_signal
        logger.info(f"[{symbol}] Данные успешно загружены. Всего свечей: {len(df_signal)}")
        return True

    except Exception as e:
        logger.error(f"Критическая ошибка при загрузке данных для {symbol}: {e}", exc_info=True)
        return False

async def append_new_candle_to_file(symbol: str, new_row_df: pd.DataFrame):
    """
    Добавляет одну новую свечу в существующий Parquet-файл.
    """
    tf = STRATEGY_PARAMETERS["SIGNAL_TIMEFRAME"]
    file_path = os.path.join(DATA_DIR, f"{symbol}_{tf}.parquet")
    
    try:
        if not os.path.exists(file_path):
            logger.error(f"[{symbol}] Не могу добавить свечу: файл {file_path} не найден.")
            return

        # Используем 'pyarrow' для дозаписи, но pd.concat проще и надежнее
        current_df = pd.read_parquet(file_path)
        updated_df = pd.concat([current_df, new_row_df])
        updated_df = updated_df[~updated_df.index.duplicated(keep='first')]
        updated_df.sort_index(inplace=True)
        
        updated_df.to_parquet(file_path)
        logger.debug(f"[{symbol}] Новая свеча ({new_row_df.index[0]}) добавлена в {file_path}.")

    except Exception as e:
        logger.error(f"[{symbol}] Ошибка при дозаписи свечи в Parquet: {e}", exc_info=True)