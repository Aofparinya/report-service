FROM python:3.13-slim
WORKDIR /app
COPY requirements.txt pyproject.toml ./
RUN pip install --no-cache-dir -r requirements.txt
COPY alembic.ini ./
COPY alembic ./alembic
COPY app ./app
COPY tests ./tests
EXPOSE 3010
CMD ["uvicorn","app.main:app","--host","0.0.0.0","--port","3010"]
