FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

EXPOSE 5000

# Workers/threads/port live in gunicorn.conf.py (keep workers = 1, see there).
CMD ["gunicorn", "-c", "gunicorn.conf.py", "app:create_app()"]
