# One image recipe for all services: docker build --build-arg SERVICE=booking .
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir --default-timeout=120 --retries 10 -r requirements.txt
COPY entrypoint.sh /entrypoint.sh
COPY shared ./shared
# SERVICE is declared after pip install so the dependency layer is shared by all 4 images
ARG SERVICE
ENV SERVICE_NAME=${SERVICE}
COPY services/${SERVICE} .
EXPOSE 8000
ENTRYPOINT ["/entrypoint.sh"]
