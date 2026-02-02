# patterns_logs.py - Bibliothèque de regex pour logs

# Apache/NGINX standard
APACHE_LOG = r'(\d+\.\d+\.\d+\.\d+) - - \[(.*?)\] "(.*?) (.*?) HTTP.*" (\d+) (\d+)'

# Extraire URL avec paramètres
URL_WITH_ID = r'\?id=(\d+)'
URL_WITH_PARAMS = r'\?(.*?)(?:\s|$)'

# Extraire timestamp
TIMESTAMP_PATTERN = r'\[(.*?)\]'

# Extraire codes HTTP
HTTP_CODE = r'HTTP.*" (\d+)'
