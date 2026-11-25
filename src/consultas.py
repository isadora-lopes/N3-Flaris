"""Consultas demonstrativas para executar depois da carga do pipeline."""
import os
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()
client = MongoClient(os.getenv("MONGO_URI", "mongodb://localhost:27017"))
db = client[os.getenv("MONGO_DB", "olist_n3")]

def show(title, cursor):
    print(f"\n--- {title} ---")
    for doc in cursor:
        print(doc)

# 1. Quantidade de pedidos por status.
show("Pedidos por status", db.orders.aggregate([
    {"$group": {"_id": "$order_status", "total": {"$sum": 1}}},
    {"$sort": {"total": -1}}
]))

# 2. Valor total de itens por pedido (preço + frete).
show("Top 10 pedidos por valor", db.orders.aggregate([
    {"$unwind": "$items"},
    {"$group": {
        "_id": "$_id",
        "valor_total": {"$sum": {"$add": ["$items.price", "$items.freight_value"]}}
    }},
    {"$sort": {"valor_total": -1}},
    {"$limit": 10}
]))

# 3. Nota média de avaliação.
show("Nota média por score", db.orders.aggregate([
    {"$unwind": "$reviews"},
    {"$group": {"_id": "$reviews.review_score", "quantidade": {"$sum": 1}}},
    {"$sort": {"_id": 1}}
]))

# 4. Pedidos por estado do cliente.
show("Pedidos por estado", db.orders.aggregate([
    {"$group": {"_id": "$customer_state", "pedidos": {"$sum": 1}}},
    {"$sort": {"pedidos": -1}},
    {"$limit": 10}
]))

client.close()
