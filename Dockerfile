FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 DATA_DIR=/app/data
WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY vkscraper ./vkscraper
COPY defaults ./defaults
RUN mkdir data && chown 1000:1000 data

USER 1000:1000
ENTRYPOINT ["python", "-m", "vkscraper"]
CMD ["--daemon"]
