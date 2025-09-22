FROM python:3.11-slim

# Installer utilitaires système utiles
RUN apt-get update && apt-get install -y --no-install-recommends \
    procps curl \
 && rm -rf /var/lib/apt/lists/*

# Copier requirements et installer les deps
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN python3 -m pip install --no-cache-dir -U pip setuptools wheel \
 && python3 -m pip install --no-cache-dir -r requirements.txt

# Copier ton code applicatif (optionnel, si tu veux l’avoir baked)
# COPY app/ /app

CMD ["tail", "-f", "/dev/null"]
