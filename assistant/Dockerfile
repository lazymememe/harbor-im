FROM python:3.13-slim
WORKDIR /app
COPY assistant/requirements.txt /app/assistant/requirements.txt
RUN pip install --no-cache-dir -r /app/assistant/requirements.txt
COPY assistant /app/assistant
USER 65532:65532
EXPOSE 8092
CMD ["python", "-m", "uvicorn", "assistant.app:app", "--host", "0.0.0.0", "--port", "8092", "--no-access-log"]
