# Pipeline de Big Data - Olist (Avaliação N3)

**Autora:** Isadora Custodio Lopes  
**Curso:** Análise e Desenvolvimento de Sistemas - UNICESUSC  
**Disciplina:** Desenvolvimento com Linguagens Disruptivas I

## 1. Objetivo

Implementar o pipeline especificado na N2 usando o Brazilian E-Commerce Public Dataset by Olist. O fluxo lê nove arquivos CSV, aplica validações e conversões, grava uma camada intermediária em Parquet e carrega documentos agregados no MongoDB.

## 2. Arquitetura

`CSV -> Apache Spark -> limpeza/transformação -> Parquet -> agregados BSON -> MongoDB`

Coleções MongoDB:
- `orders`: agregado principal com `items[]`, `payments[]` e `reviews[]`.
- `customers`: cadastro lógico por `customer_unique_id`.
- `products`: catálogo de produtos e categoria traduzida.
- `sellers`: cadastro dos vendedores.
- `geolocations`: dados auxiliares agrupados por prefixo de CEP.

## 3. Pré-requisitos

- Python 3.10 ou 3.11.
- Java 11 ou 17 (necessário para PySpark).
- Docker Desktop (ou MongoDB instalado localmente).
- Dataset Olist baixado do Kaggle: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

## 4. Preparação

1. Baixe o arquivo ZIP do Kaggle.
2. Extraia os nove CSVs diretamente para `data/raw/`.
3. Confira se os nomes estão exatamente assim:
   - `olist_orders_dataset.csv`
   - `olist_customers_dataset.csv`
   - `olist_order_items_dataset.csv`
   - `olist_order_payments_dataset.csv`
   - `olist_order_reviews_dataset.csv`
   - `olist_products_dataset.csv`
   - `olist_sellers_dataset.csv`
   - `olist_geolocation_dataset.csv`
   - `product_category_name_translation.csv`

## 5. Instalação e execução

No terminal, dentro da pasta do projeto:

```bash
python -m venv .venv
```

Windows:
```bash
.venv\Scripts\activate
```

Linux/macOS:
```bash
source .venv/bin/activate
```

Instale as dependências:
```bash
pip install -r requirements.txt
```

Crie o arquivo de configuração:
```bash
copy .env.example .env
```
No PowerShell, `copy` também funciona. Em Linux/macOS, use `cp .env.example .env`.

Inicie o MongoDB:
```bash
docker compose up -d
```

Execute o pipeline:
```bash
python main.py
```

Execute as consultas demonstrativas:
```bash
python src/consultas.py
```

## 6. Saídas esperadas

Após a execução:
- A pasta `data/processed/` conterá uma subpasta Parquet para cada CSV tratado.
- O MongoDB conterá as coleções `orders`, `customers`, `products`, `sellers` e `geolocations`.
- O terminal exibirá a quantidade de documentos carregados em cada coleção e a mensagem `[SUCESSO] Pipeline finalizado.`.
- As consultas demonstrativas retornarão pedidos por status, maiores pedidos por valor, distribuição de notas e pedidos por estado.

As contagens finais podem variar em relação às linhas brutas por causa da remoção de duplicidades, registros sem chave e filtros de consistência. A coleção de geolocalização é agregada por prefixo de CEP.

## 7. Inspeção no MongoDB Compass

Conecte em `mongodb://localhost:27017`, abra o banco `olist_n3` e inspecione as cinco coleções. Em `orders`, abra um documento e verifique os arrays `items`, `payments` e `reviews`.

## 8. Observações técnicas

- Identificadores são lidos como texto para preservar zeros à esquerda.
- Datas são convertidas para timestamp e valores numéricos para tipos apropriados.
- A carga recria as coleções do banco configurado a cada execução. Use um banco dedicado ao projeto; não aponte para uma base com dados importantes.
- A execução foi estruturada para ambiente local com Spark em modo `local[*]`; isso demonstra o pipeline sem cluster distribuído.
- O dataset histórico cobre operações de 2016 a 2018; não representa o mercado atual.
- Não versionar os CSVs, arquivos Parquet, credenciais ou o `.env` no GitHub.

## 9. Estrutura do projeto

```text
N3_Olist_Pipeline/
├── data/
│   ├── raw/          # CSVs baixados do Kaggle (não versionar)
│   └── processed/    # Parquet gerado (não versionar)
├── src/
│   ├── pipeline.py
│   └── consultas.py
├── .env.example
├── .gitignore
├── docker-compose.yml
├── main.py
├── requirements.txt
└── README.md
```

## 10. Publicação no GitHub

Crie um repositório público ou privado chamado `N3-Olist-Pipeline`. Na pasta do projeto:

```bash
git init
git add .
git commit -m "Implementa pipeline de ingestao Olist com Spark e MongoDB"
git branch -M main
git remote add origin https://github.com/SEU-USUARIO/N3-Olist-Pipeline.git
git push -u origin main
```

Substitua `SEU-USUARIO` pelo seu usuário do GitHub. Não publique o dataset bruto nem o arquivo `.env`.
