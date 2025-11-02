# Файл: telegram_bot.py
import os
import pandas as pd
from telegram.ext import Application, CommandHandler
from functools import wraps
import asyncio

from config import state, STRATEGY_PARAMETERS, HISTORY_FILE, TELEGRAM_CHAT_ID
from logging_config import logger

def restricted_access(func):
    @wraps(func)
    async def wrapped(update, context, *args, **kwargs):
        if update.effective_chat.id != TELEGRAM_CHAT_ID: return
        return await func(update, context, *args, **kwargs)
    return wrapped

class TelegramHandler:
    def __init__(self, state_instance):
        self.state = state_instance
    async def send_notification_message(self, message):
        if self.state.command_bot and TELEGRAM_CHAT_ID != 0:
            try: await self.state.command_bot.send_message(chat_id=TELEGRAM_CHAT_ID, text=message)
            except Exception as e: logger.error(f"Ошибка отправки Telegram уведомления: {e}")

@restricted_access
async def start_command(update, context):
    await update.message.reply_text("👋 Привет! Я PA-бот. Используйте /help для списка команд.")

@restricted_access
async def help_command(update, context):
    """Отправляет отформатированное сообщение помощи со списком всех команд."""
    help_text = (
        "🤖 *Список доступных команд:*\n\n"
        "`/status` - Показать ключевую сводку: общий баланс, топ-5/топ-5 пар и активные сделки.\n\n"
        "`/allbalances` - Показать полный список всех виртуальных балансов (с разбивкой на страницы, например: `/allbalances 2`).\n\n"
        "`/stats` - Показать общую статистику по всем закрытым сделкам из файла истории.\n\n"
        "`/shutdown` - Безопасно остановить бота.\n\n"
        "`/help` - Показать это сообщение помощи."
    )
    await update.message.reply_text(help_text, parse_mode='Markdown')

@restricted_access
async def status_command(update, context):
    """Отображает умную сводку: общие данные, топ-5/топ-5 балансов и активные сделки."""
    active_trades = state.active_trades
    virtual_balances = state.virtual_pair_balances
    
    status_text = f"💡 *Общий статус*\nРеальный баланс: *${state.current_total_balance:.2f}* (Начальный: *${state.initial_total_balance:.2f}*)\n\n"
    
    if virtual_balances:
        sorted_balances = sorted(virtual_balances.items(), key=lambda item: item[1], reverse=True)
        
        if len(sorted_balances) > 10:
            status_text += "💰 *Топ-5 прибыльных пар (вирт. баланс):*\n"
            for symbol, balance in sorted_balances[:5]:
                status_text += f"- `{symbol}`: ${balance:.2f}\n"
            
            status_text += "\n📉 *Топ-5 убыточных пар (вирт. баланс):*\n"
            for symbol, balance in sorted_balances[-5:]:
                status_text += f"- `{symbol}`: ${balance:.2f}\n"
            
            status_text += f"\n_(Всего отслеживается {len(sorted_balances)} пар. Для полного списка: /allbalances)_\n\n"
        else:
            status_text += "💰 *Виртуальные балансы по торгуемым парам:*\n"
            for symbol, balance in sorted_balances:
                status_text += f"- `{symbol}`: ${balance:.2f}\n"
            status_text += "\n"

    if not active_trades:
        status_text += "✅ Активных сделок нет."
    else:
        status_text += f"📊 *Активные сделки ({len(active_trades)}):*\n"
        for symbol, trade in active_trades.items():
            direction_type = "LONG" if trade['direction'] == 'long' else "SHORT"
            pattern = trade.get('pattern', 'N/A') 
            status_text += (
                f"*{symbol}* ({direction_type}) - `{pattern}`\n" 
                f"  - Вход: {trade['entry_price']:.4f}, Размер: {trade['size']}\n"
                f"  - SL/TP: {trade['stop_loss']} / {trade['take_profit']}\n")
    await update.message.reply_text(status_text, parse_mode='Markdown')

@restricted_access
async def all_balances_command(update, context):
    """Отображает полный список виртуальных балансов с разбивкой на страницы."""
    virtual_balances = state.virtual_pair_balances
    if not virtual_balances:
        await update.message.reply_text("Пока нет ни одного виртуального баланса.")
        return

    try:
        page = int(context.args[0]) if context.args else 1
    except (ValueError, IndexError):
        page = 1

    items_per_page = 30
    sorted_balances = sorted(virtual_balances.items(), key=lambda item: item[1], reverse=True)
    start_index = (page - 1) * items_per_page
    end_index = start_index + items_per_page
    page_items = sorted_balances[start_index:end_index]
    
    if not page_items:
        await update.message.reply_text(f"Страница {page} пуста.")
        return

    total_pages = (len(sorted_balances) + items_per_page - 1) // items_per_page
    
    message = f"💰 *Все виртуальные балансы (Страница {page}/{total_pages}):*\n"
    for symbol, balance in page_items:
        message += f"- `{symbol}`: ${balance:.2f}\n"
        
    await update.message.reply_text(message, parse_mode='Markdown')

@restricted_access
async def show_stats_command(update, context):
    try:
        if os.path.exists(HISTORY_FILE):
            df = pd.read_excel(HISTORY_FILE)
            
            if 'profit_loss_usd' in df.columns:
                df['profit_loss_usd'] = pd.to_numeric(df['profit_loss_usd'], errors='coerce').fillna(0)
            else:
                df['profit_loss_usd'] = 0.0

            if not df.empty:
                total_trades = len(df); 
                winning_trades = len(df[df['profit_loss_usd'] > 0])
                win_rate = (winning_trades / total_trades) * 100 if total_trades > 0 else 0
                total_pnl = df['profit_loss_usd'].sum()
                
                stats_text = (f"📈 *Статистика из {HISTORY_FILE}:*\n\n"
                              f"Всего сделок: {total_trades}\n"
                              f"Успешных: {winning_trades} ({win_rate:.2f}%)\n"
                              f"Общий результат: {total_pnl:.2f} USDT")
            else: 
                stats_text = "Файл истории пуст."
        else: 
            stats_text = "Файл истории не найден."
            
        await update.message.reply_text(stats_text, parse_mode='Markdown')
        
    except Exception as e: 
        await update.message.reply_text(f"Ошибка при чтении статистики: {e}")

@restricted_access
async def shutdown_command(update, context):
    logger.info("Получена команда на остановку от пользователя.")
    await update.message.reply_text("🛑 Начинаю безопасную остановку системы...")
    state.shutdown_event.set()

def setup_telegram_handlers(application: Application):
    application.add_handler(CommandHandler("start", start_command))
    application.add_handler(CommandHandler("help", help_command))
    application.add_handler(CommandHandler("status", status_command))
    application.add_handler(CommandHandler("allbalances", all_balances_command))
    application.add_handler(CommandHandler("stats", show_stats_command))
    application.add_handler(CommandHandler("shutdown", shutdown_command))
