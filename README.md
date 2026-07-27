# 🌤️ Pipeline ETL de Dados Climáticos de São Paulo

Pipeline ETL desenvolvido como projeto de estudo com foco em portfólio para Engenharia de Dados, demonstrando coleta automatizada, transformação e armazenamento de dados meteorológicos em uma arquitetura simples, escalável e próxima do que é usado em ambientes reais.

Referência de estudo: youtube.com/@vbluuiza

## Sumário

* [Sobre o projeto](#sobre-o-projeto)
* [Objetivo de portfólio](#objetivo-de-portfólio)
* [Arquitetura](#arquitetura)
* [Stack tecnológica](#stack-tecnológica)
* [Estrutura do projeto](#estrutura-do-projeto)
* [Como funciona o pipeline](#como-funciona-o-pipeline)
* [Pré-requisitos](#pré-requisitos)
* [Instalação e execução](#instalação-e-execução)
* [Detalhamento das etapas](#detalhamento-das-etapas)
* [O que este projeto demonstra para vagas](#o-que-este-projeto-demonstra-para-vagas)
* [Possíveis melhorias](#possíveis-melhorias)
* [Troubleshooting](#troubleshooting)
* [Contribuindo](#contribuindo)
* [Contato](#contato)

## Sobre o projeto

Este projeto implementa um pipeline ETL automatizado para coletar dados meteorológicos da cidade de São Paulo por meio da API OpenWeatherMap, tratar as informações com Pandas e armazená-las em um banco PostgreSQL com orquestração via Apache Airflow.

A proposta é simular uma esteira de dados real, cobrindo:

* extração de dados via API
* transformação e padronização de campos
* persistência em banco relacional
* automação com DAG agendada
* organização de código em camadas

Este repositório foi desenvolvido durante meus estudos, com o objetivo de reforçar fundamentos de Engenharia de Dados e apresentar um projeto sólido para compor meu portfólio profissional.

## Objetivo de portfólio

Além de funcionar como exercício técnico, este projeto foi pensado para mostrar competências que fazem diferença em processos seletivos para vagas de estágio e júnior, como:

* construção de pipelines ETL
* integração com API externa
* tratamento de dados com Pandas
* uso de banco de dados PostgreSQL
* orquestração com Airflow
* organização de projeto com boas práticas
* uso de Docker para ambiente isolado
* leitura e tratamento de timestamps, JSON e dados aninhados
* documentação clara e orientada a portfólio

## Arquitetura

O fluxo do projeto segue a lógica:

**API OpenWeatherMap → Extract → Transform → Load → PostgreSQL**

A DAG executa as etapas de forma encadeada:

1. coleta os dados da API
2. normaliza e trata o payload
3. salva o resultado em arquivo intermediário
4. carrega os dados no banco de dados
5. registra logs e permite auditoria

## Stack tecnológica

### Core

* **Python 3.14+** — linguagem principal
* **Apache Airflow 3.1.7** — orquestração do pipeline
* **PostgreSQL 14** — banco relacional
* **Docker & Docker Compose** — ambiente isolado e replicável

### Bibliotecas Python

* **pandas** — manipulação e transformação de dados
* **requests** — consumo de API
* **SQLAlchemy** — conexão com o banco
* **psycopg2** — driver PostgreSQL
* **python-dotenv** — gerenciamento de variáveis de ambiente

### Outras ferramentas

* **Redis** — broker para execução assíncrona do Airflow
* **Jupyter Notebook** — análise exploratória
* **UV** — gerenciador de pacotes Python rápido

## Estrutura do projeto

```bash
├── dags/
│   └── weather_dag.py
├── src/
│   ├── extract_data.py
│   ├── transform_data.py
│   └── load_data.py
├── notebooks/
├── data/
├── config/
│   └── .env
├── logs/
├── plugins/
├── docker-compose.yaml
├── README.md
└── main.py
```

## Como funciona o pipeline

### 1. Extract

O módulo de extração faz uma requisição HTTP para a API OpenWeatherMap, valida a resposta e salva os dados brutos em JSON.

### 2. Transform

O módulo de transformação:

* lê o JSON gerado pela extração
* converte o conteúdo em DataFrame
* normaliza colunas aninhadas
* extrai informações da lista `weather`
* remove campos desnecessários
* renomeia colunas para padronização
* converte timestamps Unix para datetime com fuso de São Paulo

### 3. Load

O módulo de carga conecta ao PostgreSQL e insere os dados tratados em uma tabela, permitindo consultas posteriores, análises e evolução do projeto.

## Pré-requisitos

Antes de executar o projeto, você precisa ter instalado:

* Docker
* Docker Compose
* Python 3.14+
* UV
* uma conta na OpenWeatherMap com API Key válida

## Instalação e execução

### 1. Clone o repositório

```bash
git clone https://github.com/seu-usuario/seu-repositorio.git
cd seu-repositorio
```

### 2. Configure a API Key

Crie o arquivo `config/.env`:

```env
API_KEY=sua_chave_api_aqui
user=airflow
password=airflow
database=airflow
```

> Importante: não versionar o arquivo `.env`.

### 3. Crie a estrutura de diretórios

```bash
mkdir -p ./dags ./logs ./plugins ./config ./data ./src ./notebooks
```

### 4. Configure a variável AIRFLOW_UID

Em ambientes Linux/WSL:

```bash
echo -e "AIRFLOW_UID=$(id -u)" > .env
```

### 5. Suba os containers

```bash
docker-compose up -d
```

### 6. Verifique se tudo iniciou corretamente

```bash
docker-compose ps
```

Os serviços esperados incluem:

* `airflow-apiserver`
* `airflow-scheduler`
* `airflow-worker`
* `airflow-triggerer`
* `postgres`
* `redis`

## Detalhamento das etapas

## ETAPA 1: EXTRACT

**Arquivo:** `src/extract_data.py`

### Responsabilidades

* realizar a chamada GET para a API
* validar o status code
* salvar o retorno bruto em `data/weather_data.json`

### Dados coletados

* temperatura atual
* temperatura mínima e máxima
* sensação térmica
* umidade
* pressão atmosférica
* velocidade e direção do vento
* cobertura de nuvens
* horário de nascer e pôr do sol
* coordenadas geográficas
* descrição do clima

## ETAPA 2: TRANSFORM

**Arquivo:** `src/transform_data.py`

### Responsabilidades

* carregar o arquivo JSON
* converter o conteúdo em DataFrame
* normalizar dados aninhados
* tratar a coluna `weather`
* remover colunas irrelevantes
* padronizar nomes das colunas
* converter timestamps para datetime

### Exemplo do tratamento de tempo

As colunas de data e hora são convertidas de Unix timestamp para datetime com fuso horário local:

```python
df[col] = pd.to_datetime(df[col], unit='s', utc=True).dt.tz_convert('America/Sao_Paulo')
```

### Resultado

Ao final da transformação, os dados ficam organizados, consistentes e prontos para carga no banco.

## ETAPA 3: LOAD

**Arquivo:** `src/load_data.py`

### Responsabilidades

* criar conexão com PostgreSQL
* inserir os dados na tabela `sp_weather`
* validar a quantidade de registros inseridos

### Exemplo de conexão

```python
engine = create_engine(
    f"postgresql+psycopg2://{user}:{password}@{host}:5432/{database}"
)
```

### Inserção dos dados

```python
df.to_sql(
    name='sp_weather',
    con=engine,
    if_exists='append',
    index=False
)
```

## DAG no Airflow

**Arquivo:** `dags/weather_dag.py`

### Configuração

```python
@dag(
    dag_id='youtube_weather_pipeline',
    schedule='0 */1 * * *',
    start_date=datetime(2026, 2, 7),
    catchup=False,
    tags=['weather', 'etl', 'airflow', 'portfolio']
)
```

### Tasks

* `extract()` → coleta os dados
* `transform()` → processa e salva temporariamente
* `load()` → carrega no PostgreSQL

### Fluxo

```python
extract() >> transform() >> load()
```

## Por que usar Parquet entre transform e load?

Durante o fluxo, o DataFrame pode ser salvo em Parquet como etapa intermediária para:

* reduzir risco de problemas de serialização
* preservar tipos de dados
* melhorar desempenho
* facilitar a troca de dados entre tasks

## O que este projeto demonstra para vagas

Este projeto é relevante para vagas de **estágio**, **júnior** e **trainee** em Engenharia de Dados porque evidencia prática com temas muito cobrados em processos seletivos:

### Competências técnicas

* consumo de API REST
* ETL
* manipulação de dados com Pandas
* SQL e banco relacional
* modelagem básica de armazenamento
* orquestração com Airflow
* Dockerização de ambiente
* tratamento de arquivos JSON
* padronização de dados e conversão de tipos
* organização de código por responsabilidade

### Competências valorizadas em portfólio

* documentação clara
* projeto reproduzível
* automação
* separação em camadas
* explicação do fluxo de dados
* uso de tecnologia de mercado
* foco em caso prático real

### Como isso ajuda em entrevistas

Você consegue explicar:

* por que escolheu Airflow
* por que usou PostgreSQL
* como tratou timestamps
* como normalizou JSON aninhado
* como garantir consistência dos dados
* como adaptar o projeto para produção

## Possíveis melhorias

Algumas evoluções naturais para transformar este projeto em uma versão ainda mais forte de portfólio:

* adicionar testes automatizados
* criar logging estruturado
* implementar tratamento de erros mais robusto
* versionar dados históricos por data de execução
* adicionar monitoramento de falhas
* criar visualizações com Power BI ou Streamlit
* publicar o projeto em nuvem
* inserir alertas por e-mail ou Slack
* adicionar validação de schema
* usar uma camada de staging e warehouse
* registrar métricas de execução da DAG

## Troubleshooting

### A DAG não aparece no Airflow

Verifique os logs do scheduler:

```bash
docker-compose logs airflow-scheduler
```

Tente reiniciar os serviços:

```bash
docker-compose restart
```

### Erro de conexão com o banco

Verifique se o container do PostgreSQL está ativo:

```bash
docker-compose ps postgres
```

### Erro 401 na API

Isso normalmente indica API Key inválida ou ausente.

Confira:

* se o arquivo `config/.env` existe
* se `API_KEY` foi preenchida corretamente
* se a conta OpenWeatherMap está ativa

### Teste manual da API

```text
https://api.openweathermap.org/data/2.5/weather?q=Sao Paulo,BR&appid=SUA_CHAVE
```

## Testes locais sem Airflow

Se quiser executar sem Docker e sem Airflow, você pode testar o fluxo manualmente:

```bash
uv pip install -e .
uv run main.py
```

> O arquivo `main.py` pode estar comentado por padrão. Basta habilitar a execução manual.

## Contribuindo

Sugestões de melhoria são bem-vindas.
Se você quiser contribuir, pode abrir uma issue ou pull request com:

* melhoria de documentação
* refatoração de código
* novos testes
* melhorias de arquitetura
* novas visualizações

## Contato

**Ruan Pablo Matos do Sacramento**

LinkedIn: `https://www.linkedin.com/in/ruan-pablo-matos/`

E-mail: `ruankinu@gmail.com`

---

## Resumo para recrutadores

Projeto de estudo em Engenharia de Dados com foco em construção de pipeline ETL automatizado, integrando API externa, tratamento de dados com Pandas, persistência em PostgreSQL e orquestração com Apache Airflow, tudo containerizado com Docker. O objetivo é demonstrar capacidade prática para atuar em rotinas de dados, manipulação de arquivos, automação de processos e organização de projetos em padrão próximo ao ambiente profissional.
