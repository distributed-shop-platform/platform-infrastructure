# Platform Infrastructure

Guía de configuración y prueba de Apache Kafka para el proyecto **distributed-shop**.

## 1) Crear el repositorio

Crear el repo `platform-infrastructure` con:

```bash
git init
```

## 2) Agregar el archivo `compose.yaml`

Crear el archivo `compose.yaml` con el siguiente contenido:

```yaml
name: distributed-shop-infrastructure

services:
  kafka:
    image: apache/kafka:4.4.0
    hostname: kafka

    ports:
      - "127.0.0.1:9092:9092"

    environment:
      # Identidad del nodo
      KAFKA_NODE_ID: 1

      # El mismo nodo actúa como broker y controller
      KAFKA_PROCESS_ROLES: broker,controller

      # Configuración KRaft
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:29093
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER

      # Listeners
      KAFKA_LISTENERS: CONTROLLER://:29093,PLAINTEXT_HOST://:9092,PLAINTEXT://:19092

      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT_HOST://localhost:9092,PLAINTEXT://kafka:19092

      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT

      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT

      # Identificador del cluster
      CLUSTER_ID: 4L6g3nShT-eMCtK--X86sw

      # Configuración para un solo broker
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR: 1

      KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0

      # Persistencia
      KAFKA_LOG_DIRS: /var/lib/kafka/data

    volumes:
      - kafka_data:/var/lib/kafka/data

    networks:
      - distributed-shop

    restart: unless-stopped

volumes:
  kafka_data:
    name: distributed-shop-kafka-data

networks:
  distributed-shop:
    name: distributed-shop-network
```

Las configuraciones más importantes en él son estas:

| Configuración | Descripción |
| :--- | :--- |
| `image` | Descarga la imagen oficial de Kafka |
| `hostname` | Identifica al servidor dentro de la red |
| `ports` | Expone Kafka en tu computadora |
| `KAFKA_PROCESS_ROLES` | Define los roles del nodo |
| `KAFKA_LISTENERS` | Define dónde escucha Kafka |
| `KAFKA_ADVERTISED_LISTENERS` | Define qué direcciones comunica a los clientes |
| `CLUSTER_ID` | Identifica el cluster KRaft |
| `volumes` | Conserva los datos |
| `networks` | Permite que otros contenedores encuentren Kafka |

## 3) Levantar Kafka

Verificar que Docker funcione (iniciar Docker Desktop en Windows):

```bash
docker --version
docker compose version
```

Verificar que la configuración del compose se esté tomando correctamente:

```bash
docker compose config
```

Si todo va bien, levantar el servicio con:

```bash
docker compose up -d
```

Esto lo que hace es:
1. Docker descarga `apache/kafka:4.4.0` si todavía no está localmente.
2. Crea la red `distributed-shop-network`.
3. Crea el volumen persistente.
4. Crea el contenedor Kafka.
5. Inicia el broker.

Podés ver que está levantado con:

```bash
docker compose ps
```

Y ver sus logs con:

```bash
docker compose logs -f kafka
```

Para ver que efectivamente Kafka funcione, ejecutar:

> **Importante:** Usar las 2 barras (`//`) al inicio de la ruta si estamos desde Windows con Git Bash.

```bash
docker compose exec kafka //opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:9092
```

## 4) Crear y verificar un topic de test

Crear el topic `test-events`:

```bash
docker compose exec kafka //opt/kafka/bin/kafka-topics.sh --create --topic test-events --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

Listar los topics existentes para ver que se creó:

```bash
docker compose exec kafka //opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

## 5) Probar Productor, Consumidor y Consumer Groups

Con `test-events` creado, vamos a comprobar tres cosas:
1. Que un productor puede publicar mensajes.
2. Que un consumidor puede recibirlos.
3. Que dos consumidores de grupos diferentes leen independientemente los mismos eventos, mientras que dentro de un mismo grupo Kafka distribuye las particiones entre los integrantes.

### 5.1 Arrancar el primer consumidor
En una terminal (desde Git Bash, dentro de `platform-infrastructure`), ejecutar y dejar abierta:

```bash
docker compose exec kafka //opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-events --from-beginning --group test-consumer-group
```

### 5.2 Arrancar el productor
En otra terminal, ejecutar:

```bash
docker compose exec kafka //opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test-events
```

Escribir algunos mensajes de prueba (uno por línea y Enter):

```text
order-created: 1001
order-created: 1002
payment-authorized: 1001
```

Deberías verlos aparecer en la terminal del consumidor. Para salir del productor, presionar `Ctrl+C`.

### 5.3 Probar con otro Consumer Group
Abrir una tercera terminal y ejecutar nuevamente el consumidor, pero con otro grupo:

```bash
docker compose exec kafka //opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic test-events --from-beginning --group audit-consumer-group
```

Al pertenecer a un grupo diferente, este consumidor también recibe todos los mensajes anteriores.

## 6) Topics del proyecto (MVP)

Dejamos de usar `test-events` y preparamos los canales de comunicación para los microservicios.

### 6.1 Definición de topics

Para el MVP vamos a utilizar estos siete topics:

| Topic | Quién publica | Quién consume |
| :--- | :--- | :--- |
| `order.events` | Order | Analytics / Dashboard |
| `inventory.commands` | Order | Inventory |
| `inventory.events` | Inventory | Order |
| `payment.commands` | Order | Payment |
| `payment.events` | Payment | Order |
| `shipping.commands` | Order | Shipping |
| `shipping.events` | Shipping | Order |

* **Commands:** Instrucciones que un servicio le envía a otro (ej. `ReserveStock`).
* **Events:** Hechos que ya sucedieron (ej. `StockReserved`).

`Order Service` actúa como orquestador de la Saga: envía los comandos y recibe los eventos con los resultados. Los microservicios no necesitan registrarse previamente en Kafka; simplemente se conectan al broker y operan sobre los topics correspondientes.

### 6.2 Crear los topics

Creamos cada topic con **3 particiones** (para distribuir mensajes y probar consumo concurrente) y **replication factor 1** (tenemos un solo broker local).

En Git Bash, desde `platform-infrastructure`, ejecutar:

```bash
for topic in order.events inventory.commands inventory.events payment.commands payment.events shipping.commands shipping.events; do docker compose exec -T kafka //opt/kafka/bin/kafka-topics.sh --create --topic "\$topic" --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1; done
```

### 6.3 Verificar los topics creados

Listar todos los topics:

```bash
docker compose exec kafka //opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

Inspeccionar el detalle y las 3 particiones de un topic en particular (por ejemplo, `inventory.commands`):

```bash
docker compose exec kafka //opt/kafka/bin/kafka-topics.sh --describe --topic inventory.commands --bootstrap-server localhost:9092
```

### 6.4 Decisión de arquitectura: Orden por `orderId`

En los microservicios (Java), todos los mensajes relacionados con un mismo pedido deben utilizar `orderId` como **key** del mensaje.

Por ejemplo:

```json
{
  "orderId": "ORD-1001",
  "productId": "PROD-20",
  "quantity": 2
}
```

Kafka utiliza esa `key` para determinar la partición destino. De esa forma, los eventos y comandos de un mismo `orderId` van siempre a la misma partición y conservan su orden cuando haya múltiples pedidos procesándose en paralelo.

## 7) Kafka Connect (Debezium)

`compose.yaml` incluye además:

- `kafka-init`: crea los siete topics de la sección 6 si no existen y termina.
- `kafka-connect`: Kafka Connect con Debezium 3.8, API REST en `http://localhost:8083`.

```bash
docker compose up -d
curl http://localhost:8083/connectors
```

Cada servicio registra su propio conector desde su repositorio. Connect guarda la configuración (incluida la contraseña de la base de datos) en el topic `connect-configs`: válido solo para desarrollo local.
