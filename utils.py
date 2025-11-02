# Файл: utils.py

import json
import os
from datetime import datetime, timezone
from config import STATE_FILE
from logging_config import logger

def save_state_to_file(bot_state):
    """
    Сохраняет все важное состояние бота (сделки, балансы) в JSON.
    """
    try:
        def convert_datetime(obj):
            if isinstance(obj, datetime):
                return obj.isoformat()
            raise TypeError(f"Object of type {obj.__class__.__name__} is not JSON serializable")

        state_to_save = {
            'active_trades': bot_state.active_trades,
            'virtual_pair_balances': bot_state.virtual_pair_balances,
            'current_total_balance': bot_state.current_total_balance,
            'initial_total_balance': bot_state.initial_total_balance,
            'last_full_recalc': bot_state.last_full_recalc # Добавлено
        }

        with open(STATE_FILE, 'w') as f:
            json.dump(state_to_save, f, indent=4, default=convert_datetime)
            
        logger.debug(f"Состояние бота сохранено в {STATE_FILE}")
    
    except Exception as e:
        logger.error(f"Ошибка при сохранении состояния: {e}")

def load_state_from_file():
    """
    Загружает полное состояние бота из JSON файла.
    Возвращает словарь со всеми ключами.
    """
    default_state = {
        'active_trades': {},
        'virtual_pair_balances': {},
        'current_total_balance': 0.0,
        'initial_total_balance': 0.0,
        'last_full_recalc': None # Добавлено
    }
    
    if not os.path.exists(STATE_FILE):
        logger.info("Файл состояния не найден. Начинаем с чистого листа.")
        return default_state

    try:
        with open(STATE_FILE, 'r') as f:
            loaded_data = json.load(f)
            
            active_trades_data = loaded_data.get('active_trades', {})
            for symbol, trade in active_trades_data.items():
                if 'entry_time' in trade and isinstance(trade['entry_time'], str):
                    trade['entry_time'] = datetime.fromisoformat(trade['entry_time'])
            
            # --- ДОБАВЛЕНО: Загрузка времени пересчета ---
            loaded_recalc_time_str = loaded_data.get('last_full_recalc')
            loaded_recalc_time = None
            if loaded_recalc_time_str:
                loaded_recalc_time = datetime.fromisoformat(loaded_recalc_time_str)
            # ---
            
            full_state = {
                'active_trades': active_trades_data,
                'virtual_pair_balances': loaded_data.get('virtual_pair_balances', {}),
                'current_total_balance': loaded_data.get('current_total_balance', 0.0),
                'initial_total_balance': loaded_data.get('initial_total_balance', 0.0),
                'last_full_recalc': loaded_recalc_time # Добавлено
            }
            
            logger.info(f"Состояние бота загружено. Активных сделок: {len(full_state['active_trades'])}, Вирт. балансов: {len(full_state['virtual_pair_balances'])}")
            return full_state
            
    except Exception as e:
        logger.error(f"Ошибка при загрузке состояния: {e}. Начинаем с чистого листа.")
        return default_state