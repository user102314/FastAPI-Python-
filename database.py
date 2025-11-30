import mysql.connector
from config import Config
import logging

logger = logging.getLogger(__name__)


class Database:
    def __init__(self):
        self.config = {
            'host': Config.DB_HOST,
            'user': Config.DB_USER,
            'password': Config.DB_PASSWORD,
            'database': Config.DB_NAME,
            'port': Config.DB_PORT
        }
        self.connection = None

    def connect(self):
        try:
            self.connection = mysql.connector.connect(**self.config)
            logger.info("✅ Connecté à la base de données avec succès")
            return self.connection
        except mysql.connector.Error as e:
            logger.error(f"❌ Échec de connexion à la base de données: {e}")
            raise

    def get_connection(self):
        if self.connection is None or not self.connection.is_connected():
            self.connect()
        return self.connection

    def close(self):
        if self.connection and self.connection.is_connected():
            self.connection.close()
            logger.info("🔌 Connexion à la base de données fermée")


db = Database()