FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

ENV PORT=7879
ENV HOST=0.0.0.0
EXPOSE 7879

CMD ["python", "app.py"]
