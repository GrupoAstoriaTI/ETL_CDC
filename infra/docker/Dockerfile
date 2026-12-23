# Imagem do consumer CDC. Contexto de build: raiz do projeto (ver infra/docker/debezium.yml).
FROM python:3.12.15-trixie

# Logs sem buffer, visíveis de imediato no "docker logs"
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Segredos (.env, bigquery_credential.json) ficam fora da imagem via .dockerignore;
# são fornecidos em tempo de execução pelo compose (env_file + volume).
COPY . .

ENTRYPOINT ["python", "main.py"]
# Subcomando padrão; sobrescreva com: docker run <imagem> connector
CMD ["consumer"]
