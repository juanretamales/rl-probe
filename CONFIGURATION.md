# Guía de Configuración (`config.yaml`)

RL Probe utiliza un archivo `config.yaml` para definir su comportamiento, políticas de seguridad y los orígenes de datos (targets) a los que expone.

El Probe tiene una filosofía **fail-closed**: si falta un parámetro obligatorio o está mal configurado, el servicio se negará a iniciar.

---

## Estructura General

El archivo se divide en 5 secciones principales:
1. `probe` (**Requerido**)
2. `server` (*Opcional*)
3. `security` (**Requerido**)
4. `audit` (*Opcional*)
5. `targets` (**Requerido**)

---

## 1. Identificación del Probe (`probe`)

Define la identidad única de este nodo.

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `id` | `string` | **Requerido** | Identificador único del Probe. Este ID es validado por RL Catalog en cada petición. |

---

## 2. Servidor HTTP (`server`)

Configuración del puerto y dirección de escucha del servicio.

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `listen_address` | `string` | *Opcional* | Dirección IP donde escuchará el servidor (ej: `0.0.0.0`). Por defecto escucha en todas las interfaces. |
| `port` | `int` | *Opcional* | Puerto TCP (ej: `8080`). |

---

## 3. Seguridad (`security`)

Define quién puede comunicarse con el Probe y cómo se validan las firmas criptográficas.

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `allowed_sources` | `[]string` | *Opcional* | Lista de bloques CIDR (ej: `10.0.0.0/8`). Si se define, el Probe rechazará peticiones de IPs que no estén en esta lista. |

### 3.1 Autenticación (`security.authentication`)

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `keys` | `[]KeyConfig` | **Requerido** | Lista de llaves permitidas. Ver detalle abajo. |
| `max_clock_skew_seconds` | `int` | *Opcional* | Margen de tiempo (en segundos) permitido para la validación de *timestamps* y prevenir ataques de repetición. |
| `mode` | `string` | *Opcional* | Si se define como `"dev"`, permite peticiones sin firma **solo desde 127.0.0.1**. ¡Nunca usar en producción! |

#### Configuración de Llaves (`keys`)
Cada llave en la lista define un algoritmo y su origen. Soporta múltiples llaves simultáneamente para rotación sin inactividad (zero-downtime).

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `id` | `string` | **Requerido** | Identificador de la llave (enviado en el header `X-RL-Key-ID`). |
| `algorithm` | `string` | **Requerido** | Algoritmo a usar: `hmac-sha256` o `ed25519`. |
| `secret_file` | `string` | *Condicional* | Ruta al archivo con el secreto (solo para `hmac-sha256`). |
| `secret_env` | `string` | *Condicional* | Nombre de la variable de entorno con el secreto (solo para `hmac-sha256`). |
| `public_key_file` | `string` | *Condicional* | Ruta al archivo con la llave pública (solo para `ed25519`). |
| `public_key_env`| `string` | *Condicional* | Nombre de la variable de entorno con la llave pública (solo para `ed25519`). |

*(Nota: Cada llave debe definir al menos un origen válido, ya sea por archivo o por variable de entorno, de acuerdo a su algoritmo).*

---

## 4. Auditoría (`audit`)

Configura el registro inmutable de consultas realizadas a los motores.

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `mode` | `string` | *Opcional* | Nivel de auditoría: `none`, `metadata` (registra quién y qué consultó), o `full`. |
| `failure_mode` | `string` | *Opcional* | Comportamiento si falla la escritura del log: `fail_open` (sigue funcionando) o `fail_closed` (rechaza la consulta de forma preventiva). |
| `archive_dir` | `string` | *Opcional* | Directorio donde se almacenarán los archivos de log históricos. |

---

## 5. Orígenes de Datos (`targets`)

Lista de bases de datos o servicios a los que este Probe tiene acceso. **Debe contener al menos 1 origen.**

### Datos Generales del Target

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `id` | `string` | **Requerido** | ID único interno para este origen de datos. |
| `connector` | `string` | **Requerido** | Motor de base de datos (ej: `postgresql`, `mysql`, `sqlserver`). |
| `host` | `string` | *Opcional* | Dirección del servidor de base de datos. (Suele ser requerido por el conector específico). |
| `port` | `int` | *Opcional* | Puerto de la base de datos. |
| `database` | `string` | *Opcional* | Nombre de la base de datos a conectar. |
| `service_name` | `string` | *Opcional* | Nombre descriptivo (depende del motor, ej: TNS en Oracle). |

### 5.1 Alcance (`scope`) - *Opcional*
Filtra y restringe a qué partes de la base de datos puede acceder RL Catalog. Esta validación se hace localmente en el Probe.

| Campo | Tipo | Estado | Descripción |
| :--- | :--- | :--- | :--- |
| `mode` | `string` | *Opcional* | `unrestricted` (sin límite) o `restricted` (aplica los filtros definidos abajo). |
| `schemas.allow` | `[]string` | *Opcional* | Lista de esquemas permitidos (ej: `["public", "ventas"]`). |
| `databases.allow`| `[]string` | *Opcional* | Lista de bases de datos permitidas. |

### 5.2 Capacidades (`capabilities`) - *Opcional*
Mapa de permisos booleanos (`true`/`false`) que define exactamente qué tipo de metadatos o consultas autoriza el Probe a extraer. **Por defecto, todos son `false`.**

| Capacidad | Descripción |
| :--- | :--- |
| `metadata` | Permite leer información general y existencia de tablas. |
| `structures` | Permite leer la estructura de columnas y sus tipos de datos. |
| `fields` | Permite enumerar o filtrar campos específicos. |
| `constraints`| Permite leer llaves primarias, foráneas y restricciones. |
| `indexes` | Permite leer la información de los índices construidos. |
| `statistics` | Permite leer el tamaño físico de tablas y filas estimadas. |
| `definitions`| Permite leer el código fuente de vistas, triggers y funciones. |
| `users` | Permite listar los usuarios de la base de datos. |
| `roles` | Permite listar los roles. |
| `memberships`| Permite ver la relación entre usuarios y roles. |
| `grants` | Permite ver los permisos otorgados sobre los distintos objetos. |
| `sample_data`| Permite extraer una pequeña muestra de los datos reales para inferencia. |

---

## Ejemplo de Configuración Completa

```yaml
probe:
  id: "probe-produccion"

server:
  listen_address: "0.0.0.0"
  port: 8080

security:
  allowed_sources:
    - "10.0.0.0/8"
  authentication:
    keys:
      - id: "key-ed25519-v1"
        algorithm: "ed25519"
        public_key_env: "RL_PUBLIC_KEY"

audit:
  mode: "metadata"
  failure_mode: "fail_closed"
  archive_dir: "/var/log/rl-probe/audit"

targets:
  - id: "pg-core"
    connector: "postgresql"
    host: "db.interno.empresa.com"
    port: 5432
    database: "core_db"
    scope:
      mode: "restricted"
      schemas:
        allow: ["public", "reportes"]
    capabilities:
      metadata: true
      structures: true
      fields: true
      constraints: true
```
