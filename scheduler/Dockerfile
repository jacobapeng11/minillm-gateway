ARG PYTHON_IMAGE=python:3.12-slim
FROM ${PYTHON_IMAGE}
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt /app/scheduler/
RUN python3 -m pip install --disable-pip-version-check --no-cache-dir -r scheduler/requirements.txt
COPY *.py scheduler.example.toml fleet.example.toml /app/scheduler/
USER 65534:65534
ENTRYPOINT ["python3", "-m", "scheduler"]
CMD ["serve", "/config/scheduler.toml"]
