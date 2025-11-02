# Файл: config.py

import os
import asyncio
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# --- Новая папка для локальных данных ---
DATA_DIR = os.path.join(BASE_DIR, "local_data")

# --- Основные настройки ---
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "YOUR_TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = int(os.getenv("TELEGRAM_CHAT_ID", 0))

BINANCE_API_KEY = os.getenv("BINANCE_API_KEY", "ВАШ_API_КЛЮЧ")
BINANCE_API_SECRET = os.getenv("BINANCE_API_SECRET", "ВАШ_API_СЕКРЕТ")
BINANCE_TESTNET = os.getenv("BINANCE_TESTNET", "False").lower() == "true"

HISTORY_FILENAME = os.getenv("HISTORY_FILE", "pa_trading_history.xlsx")
HISTORY_FILE = os.path.join(BASE_DIR, HISTORY_FILENAME)

STATE_FILENAME = "bot_state.json"
STATE_FILE = os.path.join(BASE_DIR, STATE_FILENAME)

# --- Параметры новой стратегии Price Action ---
STRATEGY_PARAMETERS = {
    "TRADING_SYMBOLS": [s.strip().upper() for s in os.getenv("TRADING_SYMBOLS", "").split(',')],
    "EXCLUDED_PAIRS": [s.strip().upper() for s in os.getenv("EXCLUDED_PAIRS", "").split(',')],
    
    "POST_ORDER_DELAY_SECONDS": int(os.getenv("POST_ORDER_DELAY_SECONDS", 10)),

    "SIGNAL_TIMEFRAME": os.getenv("SIGNAL_TIMEFRAME", "1h"),
    "SWING_LOOKBACK": int(os.getenv("SWING_LOOKBACK", 5)),

    "SL_LOOKBACK_CANDLES": int(os.getenv("SL_LOOKBACK_CANDLES", 3)),
    "ATR_PERIOD": int(os.getenv("ATR_PERIOD", 3)),
    "RISK_REWARD_RATIO": float(os.getenv("RISK_REWARD_RATIO", 3.0)),
    "MAX_TP_DISTANCE_PERCENT": float(os.getenv("MAX_TP_DISTANCE_PERCENT", 0.07)),

    "USE_VOLUME_FILTER": os.getenv("USE_VOLUME_FILTER", "True").lower() == "true",
    "VOLUME_MA_PERIOD": int(os.getenv("VOLUME_MA_PERIOD", 20)),
    "VOLUME_CONFIRMATION_FACTOR": float(os.getenv("VOLUME_CONFIRMATION_FACTOR", 1.5)),

    "ENABLE_BREAKEVEN_STOP": os.getenv("ENABLE_BREAKEVEN_STOP", "True").lower() == "true",
    "BREAKEVEN_TRIGGER_PERCENT": float(os.getenv("BREAKEVEN_TRIGGER_PERCENT", 0.80)),

    "INITIAL_MAX_POSITIONS": int(os.getenv("INITIAL_MAX_POSITIONS", 5)),
    "BALANCE_STEP_FOR_NEW_POSITION": float(os.getenv("BALANCE_STEP_FOR_NEW_POSITION", 10.0)),
    "VIRTUAL_BALANCE_PER_PAIR": float(os.getenv("VIRTUAL_BALANCE_PER_PAIR", 10.0)),
    "RISK_PERCENTAGE": float(os.getenv("RISK_PERCENTAGE", 0.10)),
    "LEVERAGE": int(os.getenv("LEVERAGE", 75)),
    "TAKER_FEE_RATE": float(os.getenv("TAKER_FEE_RATE", 0.0005)),
}

class BotState:
    def __init__(self):
        self.binance_client = None
        self.binance_testnet = BINANCE_TESTNET
        self.command_bot = None
        self.telegram_handler = None
        self.active_trades = {}
        self.candles_signal_tf = {}
        self.symbol_precisions = {}
        self.symbol_max_leverage = {}
        self.shutdown_event = asyncio.Event()
        
        # --- Система отслеживания баланса ---
        self.initial_total_balance = 0.0
        self.current_total_balance = 0.0
        self.virtual_pair_balances = {}
        
        # --- Кэш для "замороженных" свингов ---
        self.swing_cache = {}
        
        # --- ДОБАВЛЕНО: Время последнего полного пересчета свингов ---
        self.last_full_recalc = None

state = BotState()