FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY bot.py main.py scanner.py catalysts.py helius_flow.py flow_listener.py trade_guard.py pool_watcher.py trade_logger.py jito_executor.py .
RUN mkdir -p /app/data

ENV PYTHONUNBUFFERED=1
ENV BOT_DATA_DIR=/app/data

EXPOSE 8787

CMD ["python", "bot.py"]
