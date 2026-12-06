# One image for the 3 services of the demo (producer, processor, dashboard): only the command changes.
FROM python:3.12-slim
# Corporate network that inspects TLS? Drop your root CA (.crt) into certs/ (see certs/README.md).
COPY certs/ /usr/local/share/ca-certificates/extra/
RUN update-ca-certificates
ENV PIP_CERT=/etc/ssl/certs/ca-certificates.crt SSL_CERT_FILE=/etc/ssl/certs/ca-certificates.crt
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY streamsim/ streamsim/
COPY dashboard/ dashboard/
COPY .streamlit/ .streamlit/
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1 STREAM_DIR=/data
RUN mkdir -p /data /app/dashboard/static/feed && chown -R app /data /app/dashboard/static
USER app
