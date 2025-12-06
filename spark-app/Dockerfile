FROM docker.io/apache/spark:3.5.1-python3

# Passer en root pour avoir le droit d'installer des paquets
USER root

# 1. Installer les dépendances système et créer le lien python -> python3
RUN apt-get update && \
    apt-get install -y curl && \
    ln -s /usr/bin/python3 /usr/bin/python && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

# 2. Copier et installer les dépendances Python
COPY requirements.txt .
RUN pip3 install --no-cache-dir -r requirements.txt

# 3. Copier le code source
COPY app.py config.py ./

# 4. COMMANDE DE DÉMARRAGE (C'est ce qui manquait !)
# On lance explicitement le script avec python3
CMD ["python3", "app.py"]