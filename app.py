from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from database import db
from models import Stock, StockHistoryPrice
import mysql.connector
import random
import logging
import asyncio
from datetime import datetime
from contextlib import asynccontextmanager

# Configuration du logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Variable globale pour contrôler la simulation
background_task_running = False

def check_tables_exist():
    """Vérifie si les tables nécessaires existent"""
    try:
        connection = db.get_connection()
        cursor = connection.cursor()

        # Vérifier si la table stocks existe
        cursor.execute("SHOW TABLES LIKE 'stocks'")
        stocks_exists = cursor.fetchone() is not None

        # Vérifier si la table stock_history_prices existe
        cursor.execute("SHOW TABLES LIKE 'stock_history_prices'")
        history_exists = cursor.fetchone() is not None

        cursor.close()

        if not stocks_exists:
            logger.error("❌ Table 'stocks' n'existe pas")
            return False

        if not history_exists:
            logger.error("❌ Table 'stock_history_prices' n'existe pas")
            return False

        logger.info("✅ Toutes les tables nécessaires existent")
        return True

    except mysql.connector.Error as e:
        logger.error(f"❌ Erreur vérification tables: {e}")
        return False

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Démarrage
    logger.info("🚀 Démarrage de l'application Stock Price Simulator")

    # Vérifier que les tables existent avant de démarrer
    if not check_tables_exist():
        logger.error("🛑 Arrêt: Tables manquantes")
        yield
        return

    # Démarrer la simulation automatiquement
    global background_task_running
    background_task_running = True
    asyncio.create_task(simulate_price_changes())

    yield

    # Arrêt
    logger.info("🛑 Arrêt de l'application")
    background_task_running = False

app = FastAPI(
    title="Stock Price Simulator API",
    description="API pour la simulation des prix de stocks en temps réel",
    version="1.0.0",
    lifespan=lifespan
)

# ============================================================================
# CONFIGURATION CORS
# ============================================================================

# Liste des origines autorisées
origins = [
    "http://localhost:8081",  # Votre application React
    "http://localhost:3000",  # Autre port React possible
    "http://127.0.0.1:8081",
    "http://127.0.0.1:3000",
]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,  # Autorise les origines spécifiées
    allow_credentials=True,
    allow_methods=["*"],  # Autorise toutes les méthodes (GET, POST, etc.)
    allow_headers=["*"],  # Autorise tous les headers
)

# ============================================================================
# FONCTIONS UTILITAIRES
# ============================================================================

def get_all_stocks():
    """Récupère tous les stocks de la table stocks"""
    try:
        connection = db.get_connection()
        cursor = connection.cursor(dictionary=True)

        query = "SELECT * FROM stocks"
        cursor.execute(query)

        stocks = cursor.fetchall()
        cursor.close()

        logger.info(f"📊 {len(stocks)} stocks récupérés depuis la base de données")
        return stocks

    except mysql.connector.Error as e:
        logger.error(f"❌ Erreur lors de la récupération des stocks: {e}")
        raise HTTPException(status_code=500, detail=f"Erreur base de données: {e}")

def update_stock_price(stock_id: int, new_price: float):
    """Met à jour le prix d'un stock dans la table stocks"""
    try:
        connection = db.get_connection()
        cursor = connection.cursor()

        update_query = "UPDATE stocks SET prix_stock = %s WHERE id_stock = %s"
        cursor.execute(update_query, (new_price, stock_id))
        connection.commit()

        cursor.close()
        logger.debug(f"🔄 Stock {stock_id} mis à jour: prix = {new_price}")

    except mysql.connector.Error as e:
        logger.error(f"❌ Erreur mise à jour prix stock: {e}")
        raise

def insert_stock_history(stock_id: int, price: float):
    """Insère un nouvel historique de prix dans stock_history_prices"""
    try:
        connection = db.get_connection()
        cursor = connection.cursor()

        insert_query = """
        INSERT INTO stock_history_prices (id_stock, prix, date_creation) 
        VALUES (%s, %s, %s)
        """
        current_time = datetime.now()
        cursor.execute(insert_query, (stock_id, price, current_time))
        connection.commit()

        cursor.close()
        logger.debug(f"📈 Historique inséré pour stock {stock_id}: prix = {price}")
        return True

    except mysql.connector.Error as e:
        logger.error(f"❌ Erreur insertion historique: {e}")
        return False

async def simulate_price_changes():
    """Tâche background qui simule les changements de prix chaque seconde"""
    global background_task_running
    logger.info("🎯 Démarrage de la simulation des prix...")

    iteration = 0
    while background_task_running:
        try:
            iteration += 1
            stocks = get_all_stocks()

            logger.info(f"🔄 Itération {iteration} - Traitement de {len(stocks)} stocks")

            for stock in stocks:
                current_price = stock['prix_stock']

                # Générer une variation aléatoire entre -0.1 et +0.1
                variation = random.uniform(-0.1, 0.1)
                new_price = round(current_price + variation, 2)

                # Mettre à jour le prix dans la table stocks
                update_stock_price(stock['id_stock'], new_price)

                # Enregistrer dans l'historique stock_history_prices
                success = insert_stock_history(stock['id_stock'], new_price)

                if success:
                    logger.info(f"📈 {stock['nom_stock']}: {current_price} → {new_price} (variation: {variation:.2f})")
                else:
                    logger.warning(f"⚠️ Échec enregistrement historique pour {stock['nom_stock']}")

            # Attendre 1 seconde avant la prochaine itération
            await asyncio.sleep(1)

        except Exception as e:
            logger.error(f"❌ Erreur dans la simulation: {e}")
            await asyncio.sleep(1)  # Continuer même en cas d'erreur

# ============================================================================
# ROUTES API - STOCKS
# ============================================================================

@app.get("/")
async def root():
    """Page d'accueil de l'API"""
    return {
        "message": "Stock Price Simulator API",
        "status": "running",
        "simulation": background_task_running,
        "endpoints": {
            "stocks": "/stocks",
            "stock_detail": "/stocks/{id}",
            "stock_history": "/stock-history/{id}",
            "all_history": "/all-stocks-history",
            "stock_stats": "/stock-history/{id}/stats",
            "simulation_status": "/simulation/status",
            "start_simulation": "/simulation/start (POST)",
            "stop_simulation": "/simulation/stop (POST)"
        }
    }

@app.get("/stocks")
async def get_all_stocks_api():
    """Récupère tous les stocks"""
    stocks = get_all_stocks()
    return {
        "total": len(stocks),
        "stocks": stocks
    }

@app.get("/stocks/{stock_id}")
async def get_stock(stock_id: int):
    """Récupère un stock spécifique par son ID"""
    try:
        connection = db.get_connection()
        cursor = connection.cursor(dictionary=True)

        query = "SELECT * FROM stocks WHERE id_stock = %s"
        cursor.execute(query, (stock_id,))

        stock = cursor.fetchone()
        cursor.close()

        if not stock:
            raise HTTPException(status_code=404, detail="Stock non trouvé")

        return stock

    except mysql.connector.Error as e:
        raise HTTPException(status_code=500, detail=f"Erreur base de données: {e}")

# ============================================================================
# ROUTES API - HISTORIQUE DES PRIX
# ============================================================================

@app.get("/stock-history/{stock_id}")
async def get_stock_history(
        stock_id: int,
        limit: int = 100,
        offset: int = 0,
        order_by: str = "date_creation",
        order_direction: str = "desc"
):
    """
    Récupère l'historique des prix d'un stock

    Paramètres:
    - stock_id: ID du stock (obligatoire)
    - limit: Nombre maximum d'entrées à retourner (défaut: 100)
    - offset: Décalage pour la pagination (défaut: 0)
    - order_by: Champ de tri (date_creation, prix) (défaut: date_creation)
    - order_direction: Direction du tri (asc, desc) (défaut: desc)
    """
    try:
        # Validation des paramètres
        if order_by not in ["date_creation", "prix"]:
            raise HTTPException(status_code=400, detail="order_by doit être 'date_creation' ou 'prix'")

        if order_direction not in ["asc", "desc"]:
            raise HTTPException(status_code=400, detail="order_direction doit être 'asc' ou 'desc'")

        connection = db.get_connection()
        cursor = connection.cursor(dictionary=True)

        # Construire la requête avec les paramètres
        query = f"""
        SELECT * FROM stock_history_prices 
        WHERE id_stock = %s 
        ORDER BY {order_by} {order_direction.upper()}
        LIMIT %s OFFSET %s
        """

        cursor.execute(query, (stock_id, limit, offset))
        history = cursor.fetchall()

        # Récupérer le total pour la pagination
        count_query = "SELECT COUNT(*) as total FROM stock_history_prices WHERE id_stock = %s"
        cursor.execute(count_query, (stock_id,))
        total_result = cursor.fetchone()
        total = total_result['total'] if total_result else 0

        cursor.close()

        return {
            "stock_id": stock_id,
            "history": history,
            "pagination": {
                "total": total,
                "limit": limit,
                "offset": offset,
                "has_more": (offset + len(history)) < total
            }
        }

    except mysql.connector.Error as e:
        raise HTTPException(status_code=500, detail=f"Erreur base de données: {e}")

@app.get("/all-stocks-history")
async def get_all_stocks_history(
        days: int = 7,
        limit_per_stock: int = 50
):
    """
    Récupère l'historique de tous les stocks groupés par stock

    Paramètres:
    - days: Nombre de jours d'historique à récupérer (défaut: 7)
    - limit_per_stock: Nombre maximum d'entrées par stock (défaut: 50)
    """
    try:
        connection = db.get_connection()
        cursor = connection.cursor(dictionary=True)

        # Récupérer tous les stocks
        stocks_query = "SELECT id_stock, nom_stock FROM stocks"
        cursor.execute(stocks_query)
        stocks = cursor.fetchall()

        result = {}

        for stock in stocks:
            # Pour chaque stock, récupérer l'historique
            history_query = """
            SELECT * FROM stock_history_prices 
            WHERE id_stock = %s 
            AND date_creation >= DATE_SUB(NOW(), INTERVAL %s DAY)
            ORDER BY date_creation DESC 
            LIMIT %s
            """
            cursor.execute(history_query, (stock['id_stock'], days, limit_per_stock))
            history = cursor.fetchall()

            result[stock['id_stock']] = {
                "nom_stock": stock['nom_stock'],
                "history": history,
                "count": len(history)
            }

        cursor.close()

        return {
            "total_stocks": len(stocks),
            "days_history": days,
            "data": result
        }

    except mysql.connector.Error as e:
        raise HTTPException(status_code=500, detail=f"Erreur base de données: {e}")

@app.get("/stock-history/{stock_id}/stats")
async def get_stock_history_stats(stock_id: int, days: int = 30):
    """
    Récupère les statistiques d'un stock sur une période

    Paramètres:
    - stock_id: ID du stock
    - days: Nombre de jours pour les statistiques (défaut: 30)
    """

    try:
        connection = db.get_connection()
        cursor = connection.cursor(dictionary=True)

        # Vérifier si le stock existe
        stock_query = "SELECT nom_stock FROM stocks WHERE id_stock = %s"
        cursor.execute(stock_query, (stock_id,))
        stock = cursor.fetchone()

        if not stock:
            raise HTTPException(status_code=404, detail="Stock non trouvé")

        # Statistiques de base
        stats_query = """
        SELECT 
            COUNT(*) as total_entries,
            MIN(prix) as prix_min,
            MAX(prix) as prix_max,
            AVG(prix) as prix_moyen,
            MIN(date_creation) as date_debut,
            MAX(date_creation) as date_fin
        FROM stock_history_prices 
        WHERE id_stock = %s 
        AND date_creation >= DATE_SUB(NOW(), INTERVAL %s DAY)
        """
        cursor.execute(stats_query, (stock_id, days))
        stats = cursor.fetchone()

        # Dernier prix
        last_price_query = """
        SELECT prix FROM stock_history_prices 
        WHERE id_stock = %s 
        ORDER BY date_creation DESC 
        LIMIT 1
        """
        cursor.execute(last_price_query, (stock_id,))
        last_price_result = cursor.fetchone()
        last_price = last_price_result['prix'] if last_price_result else None

        # Prix de début et fin pour calculer l'évolution
        evolution_query = """
        SELECT 
            (SELECT prix FROM stock_history_prices 
             WHERE id_stock = %s 
             AND date_creation >= DATE_SUB(NOW(), INTERVAL %s DAY)
             ORDER BY date_creation ASC LIMIT 1) as prix_debut,
            (SELECT prix FROM stock_history_prices 
             WHERE id_stock = %s 
             ORDER BY date_creation DESC LIMIT 1) as prix_fin
        """
        cursor.execute(evolution_query, (stock_id, days, stock_id))
        evolution = cursor.fetchone()

        cursor.close()

        # Calcul de l'évolution
        evolution_percent = 0
        if evolution and evolution['prix_debut'] and evolution['prix_fin'] and evolution['prix_debut'] > 0:
            evolution_percent = ((evolution['prix_fin'] - evolution['prix_debut']) / evolution['prix_debut']) * 100

        return {
            "stock_id": stock_id,
            "nom_stock": stock['nom_stock'],
            "period_days": days,
            "statistics": {
                **stats,
                "dernier_prix": last_price,
                "evolution_pourcentage": round(evolution_percent, 2),
                "prix_debut": evolution['prix_debut'] if evolution else None,
                "prix_fin": evolution['prix_fin'] if evolution else None
            }
        }

    except mysql.connector.Error as e:
        raise HTTPException(status_code=500, detail=f"Erreur base de données: {e}")

# ============================================================================
# ROUTES API - SIMULATION
# ============================================================================

@app.get("/simulation/status")
async def get_simulation_status():
    """Récupère le statut de la simulation"""
    return {
        "simulation_running": background_task_running,
        "message": "Simulation en cours" if background_task_running else "Simulation arrêtée"
    }

@app.post("/simulation/start")
async def start_simulation():
    """Démarre la simulation manuellement"""
    global background_task_running
    if background_task_running:
        return {"message": "La simulation est déjà en cours"}

    background_task_running = True
    asyncio.create_task(simulate_price_changes())
    return {"message": "Simulation démarrée avec succès"}

@app.post("/simulation/stop")
async def stop_simulation():
    """Arrête la simulation manuellement"""
    global background_task_running
    background_task_running = False
    return {"message": "Simulation arrêtée avec succès"}

# ============================================================================
# LANCEMENT DE L'APPLICATION
# ============================================================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("app:app", host="0.0.0.0", port=8000, reload=True)