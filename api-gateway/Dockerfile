FROM python:3.15-slim
WORKDIR /app
COPY app.py adapters.py constants.py pagination.py snapshot_store.py dummyjson_adapter.py providers.json demo_rows.json ./
COPY integrations/ ./integrations/
RUN mkdir -p /app/snapshots && chown 65532:65532 /app/snapshots
USER 65532:65532
EXPOSE 8000
CMD ["python", "-B", "-u", "app.py"]
