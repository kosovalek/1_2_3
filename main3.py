# Файл: main3.py

import asyncio
import dotenv
from datetime import datetime, timezone
dotenv.load_dotenv()

from config import state, TELEGRAM_BOT_TOKEN, BINANCE_API_KEY, BINANCE_API_SECRET, STRATEGY_PARAMETERS
from logging_config import logger
from telegram.ext import ApplicationBuilder
from binance.async_client import AsyncClient
from telegram_bot import TelegramHandler, setup_telegram_handlers
from binance_websocket import listen_to_binance_websockets, initialize_bot_data
from pa_strategy import PAStrategyExecutor
from utils import save_state_to_file, load_state_from_file

async def send_heartbeat_notifications(start_time):
    """Отправляет периодические уведомления о работе бота."""
    await asyncio.sleep(10)
    while not state.shutdown_event.is_set():
        try:
            active_trades_count = len(state.active_trades)
            active_trades_symbols = ", ".join(state.active_trades.keys()) if active_trades_count > 0 else "нет"
            uptime = datetime.now() - start_time
            
            # --- ДОБАВЛЕНО: Информация о последнем пересчете ---
            recalc_info = "Еще не проводился"
            if state.last_full_recalc:
                time_since_recalc = datetime.now(timezone.utc) - state.last_full_recalc
                recalc_info = f"{str(time_since_recalc).split('.')[0]} назад"
            # ---
            
            message = (
                f"✅ Система [PA] работает в штатном режиме.\n"
                f"🕒 Uptime: {str(uptime).split('.')[0]}\n"
                f"📈 Активных сделок: {active_trades_count} ({active_trades_symbols})\n"
                f"🗓️ Полный пересчет свингов: {recalc_info}"
            )
            await state.telegram_handler.send_notification_message(message)
            # Ожидаем 12 часов или пока не сработает событие остановки
            shutdown_wait_task = asyncio.create_task(state.shutdown_event.wait())
            await asyncio.wait([shutdown_wait_task], timeout=12 * 60 * 60)
        except Exception as e:
            logger.error(f"Ошибка в heartbeat: {e}")
            await asyncio.sleep(60)

async def send_startup_notification():
    """Отправляет уведомление о запуске."""
    trading_pairs_count = len(STRATEGY_PARAMETERS["TRADING_SYMBOLS"])
    resumed_trades_count = len(state.active_trades)
    
    startup_message = f"🚀 Система [PA] успешно запущена!\n\n"
    if resumed_trades_count > 0:
        resumed_symbols = ", ".join(state.active_trades.keys())
        startup_message += f"Возобновлено управление для {resumed_trades_count} сделок: {resumed_symbols}\n"

    startup_message += (
        f"Торговая стратегия: Price Action (1-2-3 Pattern)\n"
        f"Таймфрейм: {STRATEGY_PARAMETERS['SIGNAL_TIMEFRAME']}\n"
        f"Отслеживаемые активы: {trading_pairs_count} пар."
    )
    logger.info(startup_message)
    await state.telegram_handler.send_notification_message(startup_message)

async def main():
    start_time = datetime.now()
    logger.info("Запуск PA системы...")
    
    logger.info("Загрузка состояния из файла...")
    loaded_state = load_state_from_file()
    state.active_trades = loaded_state['active_trades']
    state.virtual_pair_balances = loaded_state['virtual_pair_balances']
    state.current_total_balance = loaded_state['current_total_balance']
    state.initial_total_balance = loaded_state['initial_total_balance']
    state.last_full_recalc = loaded_state['last_full_recalc'] # <-- ДОБАВЛЕНО
    
    if not TELEGRAM_BOT_TOKEN or TELEGRAM_BOT_TOKEN == "YOUR_TELEGRAM_BOT_TOKEN":
        logger.critical("Токен Telegram бота не задан в .env файле! Завершение работы."); return
        
    application = ApplicationBuilder().token(TELEGRAM_BOT_TOKEN).build()
    state.command_bot = application.bot
    logger.info("Telegram бот инициализирован.")

    telegram_handler = TelegramHandler(state)
    state.telegram_handler = telegram_handler

    if not all([BINANCE_API_KEY != "ВАШ_API_КЛЮЧ", BINANCE_API_SECRET != "ВАШ_API_СЕКРЕТ"]):
        message = "⚠️ Ключи API не заданы в .env файле!"; logger.critical(message)
        await telegram_handler.send_notification_message(f"🔥 {message}"); return

    try:
        state.binance_client = await AsyncClient.create(api_key=BINANCE_API_KEY, api_secret=BINANCE_API_SECRET, testnet=state.binance_testnet)
        logger.info("Клиент Binance AsyncClient создан.")
        
        if not await initialize_bot_data():
            message = "🔥 Критическая ошибка при инициализации данных. Запуск отменен."; logger.critical(message)
            await telegram_handler.send_notification_message(message)
            if state.binance_client: await state.binance_client.close_connection()
            return
    except Exception as e:
        message = f"🔥 Критическая ошибка при подключении к Binance: {e}"; logger.critical(message, exc_info=True)
        await telegram_handler.send_notification_message(message)
        if state.binance_client: await state.binance_client.close_connection()
        return

    event = asyncio.Event()
    strategy_executor = PAStrategyExecutor(state, telegram_handler)
    setup_telegram_handlers(application)
    tasks = []
    try:
        await application.initialize()
        await application.start()
        await application.updater.start_polling()
        logger.info("Telegram бот запущен и слушает команды.")
        
        await send_startup_notification()

        binance_task = asyncio.create_task(listen_to_binance_websockets(strategy_executor, event))
        heartbeat_task = asyncio.create_task(send_heartbeat_notifications(start_time))
        tasks = [binance_task, heartbeat_task]
        
        logger.info("Система успешно запущена. Все сервисы работают.")
        
        await state.shutdown_event.wait()

    except Exception as e:
        logger.critical(f"Произошла критическая ошибка в главном цикле: {e}", exc_info=True)
    finally:
        logger.info("Получен сигнал на завершение работы. Начинаю остановку...")
        
        save_state_to_file(state)
        
        if application.updater and application.updater._running: await application.updater.stop()
        if application.running: await application.stop(); await application.shutdown()
        for task in tasks: task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        if state.binance_client: await state.binance_client.close_connection(); logger.info("Сессия клиента Binance успешно закрыта.")
        
        logger.info("Система успешно остановлена.")

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Система остановлена вручную (Ctrl+C).")