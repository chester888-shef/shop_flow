FROM python:3.12-slim

ARG SERVICE
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY constraints.txt /tmp/constraints.txt
COPY services/${SERVICE}/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -c /tmp/constraints.txt -r /tmp/requirements.txt
COPY packages/shopflow_common /tmp/shopflow_common
RUN pip install --no-cache-dir -c /tmp/constraints.txt /tmp/shopflow_common && rm -rf /tmp/shopflow_common
COPY services/${SERVICE}/ /app/

USER 10001:10001
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
