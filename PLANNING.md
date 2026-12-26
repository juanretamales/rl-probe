# RL Probe — Planning V1

## 1. Propósito de este documento

Este archivo define el alcance, las decisiones arquitectónicas y las reglas de implementación de **RL Probe V1**.

Está dirigido principalmente a asistentes de IA y agentes de desarrollo. Debe utilizarse como fuente de verdad antes de diseñar, generar o modificar código del proyecto.

El `README.md` debe mantenerse orientado al público: descripción breve, instalación, configuración básica y uso. Las decisiones internas, restricciones, fases y criterios de seguridad deben mantenerse en este archivo.

---

## 2. Visión del componente

RL Probe es un servicio independiente escrito en Go que se instala cerca de las fuentes de datos y expone, mediante una API HTTP controlada, información técnica autorizada hacia RL Catalog.

Su función no es administrar las fuentes ni ejecutar cambios sobre ellas. Su responsabilidad es:

1. recibir solicitudes de RL Catalog;
2. realizar monitoreo de salud en background (polling controlado);
3. autenticar y validar el origen de la solicitud;
4. aplicar una política local independiente;
5. consultar únicamente los targets permitidos;
6. devolver solo la información autorizada o métricas históricas;
7. registrar localmente toda consulta realizada;
8. preservar evidencia auditable de su operación.

RL puede solicitar información, pero **RL Probe conserva la decisión final sobre lo que puede consultar y exportar**.

---

## 3. Principios arquitectónicos

### 3.1 Independencia de RL Catalog

RL Probe debe ejecutarse como un proceso independiente y tener:

- configuración propia;
- puerto propio;
- ciclo de despliegue propio;
- logs propios;
- política local propia;
- credenciales de conexión propias;
- versionado y releases independientes.

No debe requerir estar instalado en el mismo servidor que RL Catalog.

### 3.2 Seguridad local prevalente

La configuración local del Probe siempre prevalece sobre cualquier solicitud enviada por RL.

El alcance efectivo de una consulta es la intersección entre:

```text
Solicitud de RL
∩ Política local del Probe
∩ Permisos reales de la credencial del motor
= Resultado exportable
```

RL nunca debe poder ampliar remotamente los permisos definidos en el Probe.

### 3.3 Solo lectura en V1

La V1 es estrictamente de solo lectura.

Permitido:

- descubrir bases, esquemas, tablas, vistas y columnas;
- obtener metadata técnica;
- obtener estadísticas autorizadas y métricas de salud (uptime);
- obtener usuarios, roles, membresías y grants cuando estén permitidos;
- devolver resultados hacia RL;
- registrar y archivar auditoría.

Fuera de alcance:

- crear o modificar usuarios;
- otorgar o revocar privilegios;
- crear, modificar o eliminar objetos;
- ejecutar DDL o DML arbitrario;
- actuar como proxy SQL genérico;
- administrar la base de datos;
- ejecutar consultas proporcionadas libremente por RL.

### 3.4 Consultas predefinidas

RL no debe enviar SQL arbitrario.

La API debe aceptar solicitudes semánticas, por ejemplo:

```json
{
  "target": "postgres-produccion",
  "resources": ["structures", "fields", "grants"]
}
```

Cada conector debe traducir estas capacidades a consultas internas controladas y mantenidas por el propio Probe.

### 3.5 Un binario, múltiples targets

El mismo binario puede conectarse a uno o varios targets.

La unidad de despliegue recomendada es una instancia del Probe por:

- zona de red;
- límite de seguridad;
- ambiente;
- organización administradora;
- necesidad de aislamiento.

No debe existir un binario diferente por cada base de datos ni por cada `DataSourceType`.

---

## 4. Nombre y repositorio

Nombre recomendado:

```text
rl-probe
```

El proyecto debe vivir en un repositorio separado de `rl-catalog`.

Razones:

- lenguaje diferente;
- despliegue independiente;
- releases independientes;
- ciclo de seguridad independiente;
- puede instalarse en redes donde RL Catalog no reside;
- puede haber múltiples Probe asociados a una sola instalación de RL.

Nombre del binario:

```text
rl-probe
```

---

## 5. Alcance funcional de V1

### 5.1 Motores iniciales

La arquitectura debe permitir múltiples conectores, pero la implementación debe hacerse de forma incremental.

Orden sugerido:

1. PostgreSQL;
2. SQL Server;
3. Oracle.

No implementar todos simultáneamente sin cerrar primero el contrato común del conector y validar un motor completo.

### 5.2 Capacidades normalizadas

Las capacidades expuestas por la API deben usar nombres comunes, aunque cada motor tenga conceptos nativos distintos.

Capacidades iniciales:

```text
metadata
structures
fields
constraints
indexes
statistics
definitions
users
roles
memberships
grants
sample_data
```

Semántica:

- `metadata`: servidores, bases, esquemas y tipos generales disponibles;
- `structures`: tablas, vistas, materialized views u objetos equivalentes;
- `fields`: columnas, tipos, nulabilidad y valores por defecto;
- `constraints`: PK, FK, unique y checks;
- `indexes`: índices y propiedades relevantes;
- `statistics`: tamaños, cantidades y estadísticas técnicas autorizadas;
- `definitions`: definiciones de vistas, procedimientos o DDL autorizado;
- `users`: usuarios o principals;
- `roles`: roles definidos;
- `memberships`: pertenencia de usuarios o roles;
- `grants`: privilegios sobre objetos o sistemas;
- `sample_data`: filas o valores reales.

`sample_data` debe permanecer deshabilitado por defecto.

### 5.3 Normalización y datos nativos

La API debe devolver un modelo normalizado para RL y, cuando corresponda, conservar el tipo nativo del motor.

Ejemplo:

```json
{
  "principal_type": "user",
  "name": "report_reader",
  "native_type": "DATABASE_USER"
}
```

No perder información nativa importante durante la normalización.

---

## 6. Configuración local

Formato inicial recomendado: YAML.

Ejemplo conceptual:

```yaml
probe:
  id: probe-finanzas-01

server:
  listen_address: 0.0.0.0
  port: 9187

security:
  allowed_sources:
    - 10.20.30.15/32

  authentication:
    mode: hmac-sha256
    key_id: rl-production
    secret_file: /run/secrets/rl_probe_secret
    max_clock_skew_seconds: 120

targets:
  - id: postgres-produccion
    connector: postgresql
    host: postgres01.internal
    port: 5432
    database: produccion

    scope:
      mode: restricted
      schemas:
        allow:
          - public

    capabilities:
      metadata: true
      structures: true
      fields: true
      constraints: true
      indexes: true
      statistics: true
      definitions: false
      users: false
      roles: false
      memberships: false
      grants: false
      sample_data: false

    monitoring:
      enabled: true
      interval: "30s"
      retention_days: 7

  - id: oracle-odar
    connector: oracle
    host: oracle01.internal
    port: 1521
    service_name: ODAR

    scope:
      mode: unrestricted

    capabilities:
      metadata: true
      structures: true
      fields: true
      constraints: true
      indexes: true
      statistics: true
      definitions: false
      users: true
      roles: true
      memberships: true
      grants: true
      sample_data: false

  - id: sqlserver-bi
    connector: sqlserver
    host: sqlserver01.internal
    port: 1433

    scope:
      mode: restricted
      databases:
        allow:
          - mydatabase

    capabilities:
      metadata: true
      structures: true
      fields: true
      constraints: true
      indexes: true
      statistics: true
      definitions: false
      users: false
      roles: true
      memberships: true
      grants: true
      sample_data: false
```

### 6.1 Reglas de configuración

- Todo target debe tener un `id` único.
- Todo target debe declarar explícitamente su `connector`.
- Los secretos no deben almacenarse en el YAML.
- Las credenciales deben obtenerse desde archivos protegidos, variables de entorno o secret stores.
- La ausencia de una capability debe interpretarse como `false`.
- El alcance debe ser explícito.
- `unrestricted` significa todo lo visible para la credencial, no acceso administrativo irrestricto.
- El Probe debe rechazar una configuración inválida al iniciar.
- Debe existir un comando para validar configuración sin iniciar el servidor.

Ejemplo futuro:

```bash
rl-probe config validate --config /etc/rl-probe/config.yml
```

---

## 7. Seguridad de comunicación

### 7.1 Capas mínimas

La V1 debe combinar:

1. HTTPS/TLS;
2. allowlist de IP o CIDR;
3. secreto único por instalación del Probe;
4. firma HMAC-SHA-256 por solicitud;
5. timestamp;
6. nonce;
7. política local de targets y capabilities;
8. credenciales de base de datos de solo lectura.

### 7.2 Credencial por Probe

Cada instalación debe tener una clave independiente.

No usar una clave global compartida por todos los Probe.

Ejemplo:

```text
probe-finanzas-01 -> secreto A
probe-odar-01     -> secreto B
probe-bi-01       -> secreto C
```

Esto permite rotación, revocación y auditoría individual.

### 7.3 Firma de solicitudes

La clave no debe enviarse directamente en cada request.

RL debe firmar una representación canónica de la solicitud:

```text
HMAC-SHA256(
  secret,
  method + path + timestamp + nonce + body_hash
)
```

Headers conceptuales:

```http
X-RL-Probe-ID: probe-finanzas-01
X-RL-Key-ID: rl-production
X-RL-Timestamp: 1784582400
X-RL-Nonce: 80b1e493...
X-RL-Signature: sha256=ab34cd...
```

El Probe debe validar:

- IP de origen permitida;
- `probe_id` correcto;
- `key_id` vigente;
- timestamp dentro de la ventana aceptada;
- nonce no reutilizado;
- firma HMAC válida;
- cuerpo sin modificaciones.

### 7.4 Rotación de claves

El diseño debe permitir temporalmente una clave activa y una anterior.

Estados sugeridos:

```text
ACTIVE
GRACE
REVOKED
EXPIRED
```

La clave de autenticación de API no debe reutilizarse para firmar archivos de auditoría.

### 7.5 Secretos

Nunca registrar:

- claves HMAC;
- contraseñas;
- connection strings completas;
- private keys;
- tokens;
- cookies;
- headers de autorización sin redacción.

---

## 8. Política de autorización local

### 8.1 Evaluación

Por cada solicitud:

1. autenticar a RL;
2. ubicar el target;
3. validar que el target esté habilitado;
4. validar capabilities solicitadas;
5. aplicar scope local;
6. comprobar permisos efectivos del motor;
7. ejecutar consultas controladas;
8. devolver resultado completo, parcial o denegado;
9. registrar auditoría.

### 8.2 Respuesta parcial

Para inventarios, el Probe puede devolver la intersección permitida y declarar explícitamente lo rechazado.

Ejemplo:

```json
{
  "target": "postgres-produccion",
  "partial": true,
  "returned_capabilities": ["structures", "fields"],
  "denied_capabilities": [
    {
      "capability": "users",
      "reason": "disabled_by_local_policy"
    }
  ]
}
```

Nunca filtrar silenciosamente sin informar a RL que el resultado fue parcial.

### 8.3 Rechazo

Rechazar completamente cuando:

- la autenticación falla;
- el target no existe o está deshabilitado;
- la solicitud contiene SQL arbitrario;
- se solicita una operación de escritura;
- no puede garantizarse auditoría para una consulta sensible;
- la configuración local exige comportamiento estricto.

---

## 9. API V1

La API debe ser pequeña, versionada y explícita.

Endpoints conceptuales:

```text
GET  /health/live
GET  /health/ready
GET  /v1/capabilities
GET  /v1/targets
POST /v1/query
POST /v1/users
GET  /v1/query/{request_id}/status
GET  /v1/targets/{target_id}/metrics
PUT  /v1/targets/{target_id}/monitoring
```

### 9.1 Health checks

`/health/live`:

- confirma que el proceso está vivo;
- no consulta bases de datos;
- no expone información sensible.

`/health/ready`:

- confirma que la configuración es válida;
- confirma disponibilidad de componentes internos;
- no debe exponer credenciales ni detalles innecesarios.

### 9.2 Targets visibles

`GET /v1/targets` no debe devolver secretos, hosts internos ni credenciales salvo que se decida explícitamente.

Debe exponer solo identificadores y capacidades autorizadas para el cliente autenticado.

### 9.3 Query

`POST /v1/query` debe aceptar una solicitud declarativa.

Ejemplo:

```json
{
  "target": "postgres-produccion",
  "resources": ["structures", "fields"],
  "scope": {
    "schemas": ["public"]
  }
}
```

No aceptar consultas SQL libres.

---

## 10. Arquitectura interna sugerida

```text
rl-probe/
├── cmd/
│   └── rl-probe/
│       └── main.go
├── internal/
│   ├── app/
│   ├── config/
│   ├── server/
│   ├── api/
│   ├── auth/
│   ├── policy/
│   ├── audit/
│   ├── archive/
│   ├── connectors/
│   │   ├── connector.go
│   │   ├── postgresql/
│   │   ├── sqlserver/
│   │   └── oracle/
│   ├── domain/
│   └── observability/
├── configs/
├── docs/
├── testdata/
├── go.mod
├── README.md
└── PLANNING.md
```

### 10.1 Contrato de conector

El contrato común debe evitar acoplar la API a un motor específico.

Conceptualmente debe soportar:

```text
Connect
Ping
Capabilities
DiscoverMetadata
DiscoverStructures
DiscoverFields
DiscoverConstraints
DiscoverIndexes
DiscoverStatistics
DiscoverDefinitions
DiscoverPrincipals
DiscoverRoles
DiscoverMemberships
DiscoverGrants
Close
```

No crear una interfaz enorme sin validar primero las necesidades reales del primer conector.

Se permite dividir interfaces por capability para evitar implementaciones vacías.

### 10.2 Errores normalizados

Categorías sugeridas:

```text
CONFIGURATION_ERROR
AUTHENTICATION_FAILED
SOURCE_NOT_ALLOWED
TARGET_NOT_FOUND
TARGET_DISABLED
CAPABILITY_DENIED
SCOPE_DENIED
CONNECTIVITY_ERROR
CREDENTIAL_ERROR
QUERY_ERROR
PARTIAL_RESULT
AUDIT_WRITE_ERROR
INTERNAL_ERROR
```

No devolver mensajes internos del driver sin sanitizar.

---

## 11. Auditoría local

### 11.1 Separación de registros

El Probe debe mantener tres flujos separados:

```text
application log
-> inicio, errores técnicos, conectividad y diagnóstico

audit log
-> solicitudes, decisiones de autorización y resultados

response archive
-> cuerpo completo de respuestas cuando esté habilitado
```

No mezclar logs operacionales con evidencia de auditoría.

### 11.2 Contenido mínimo del audit log

Cada consulta debe registrar:

- timestamp UTC;
- identificador único del evento;
- `request_id`;
- `probe_id`;
- `key_id` del cliente;
- IP de origen;
- endpoint y método;
- target solicitado;
- capabilities solicitadas;
- capabilities permitidas;
- capabilities denegadas;
- scope solicitado;
- scope efectivo;
- estado final;
- código HTTP;
- cantidad de registros retornados;
- tamaño de respuesta;
- duración;
- indicador de respuesta archivada;
- hash de respuesta cuando corresponda.

### 11.3 Modos de almacenamiento

Modos válidos para solicitudes y respuestas:

```text
none
metadata
full
```

Configuración segura por defecto:

```yaml
audit:
  requests:
    mode: metadata

  responses:
    mode: metadata
```

`full` debe habilitarse explícitamente.

### 11.4 Redacción obligatoria

Incluso en modo `full`, redactar:

```text
authorization
password
secret
token
private_key
connection_string
cookie
```

La redacción debe ocurrir antes de escribir en disco.

---

## 12. Archivo histórico de auditoría

### 12.1 Objetivo

El sistema debe inspirarse en el patrón de archive log de Oracle:

```text
segmento activo
-> cierre controlado
-> sellado
-> hash
-> firma
-> archivo histórico
-> verificación
-> retención
-> eliminación controlada
```

No usar `archivelog` como nombre interno para evitar confusión con Oracle.

Nombres recomendados:

```text
Audit Segment
Sealed Audit Segment
Audit Archive
Audit Chain
```

### 12.2 Segmentación

El audit log activo debe rotar por:

- tamaño máximo;
- antigüedad máxima;
- cambio de día;
- apagado controlado;
- orden administrativa futura.

Nombre sugerido:

```text
audit-20260720-000001.jsonl.gz
```

Una vez cerrado, el segmento no debe modificarse.

### 12.3 Integridad encadenada

Cada segmento debe incluir el hash del segmento anterior.

```text
segmento N.previous_hash = SHA256(segmento N-1)
```

El manifiesto debe incluir al menos:

```json
{
  "segment_id": "20260720-000003",
  "probe_id": "probe-finanzas-01",
  "created_at": "2026-07-20T22:40:00Z",
  "closed_at": "2026-07-20T23:10:00Z",
  "first_event_id": "01K0ABC001",
  "last_event_id": "01K0ABC982",
  "records": 982,
  "previous_segment_hash": "c4c1f2...",
  "content_sha256": "0e8ad1...",
  "signature": "..."
}
```

### 12.4 Firma

V1 puede usar HMAC-SHA-256 con una clave exclusiva para auditoría.

No reutilizar la clave de comunicación con RL.

La arquitectura debe permitir migrar posteriormente a firma asimétrica, preferentemente Ed25519.

### 12.5 Estados

Estados sugeridos:

```text
ACTIVE
CLOSED
SEALED
EXPORTED
VERIFIED
EXPIRED
DELETED
ERROR
```

Flujo esperado:

```text
ACTIVE -> CLOSED -> SEALED -> EXPORTED -> VERIFIED -> EXPIRED -> DELETED
```

### 12.6 Almacenamiento

Estructura sugerida:

```text
/var/lib/rl-probe/audit/
├── active/
│   └── audit-current.jsonl
├── archive/
│   └── 2026/07/20/
│       ├── audit-20260720-000001.jsonl.gz
│       └── audit-20260720-000001.manifest.json
├── responses/
│   └── 2026/07/20/
└── catalog/
    └── audit-index.jsonl
```

### 12.7 Retención

La eliminación debe obedecer políticas explícitas.

No eliminar un segmento cuando:

- no haya sido sellado;
- falle la validación de integridad;
- no haya sido exportado cuando la política lo exija;
- no haya sido verificado;
- exista retención legal;
- esté marcado para investigación.

### 12.8 Destino externo

La V1 puede comenzar con almacenamiento local, pero el diseño debe permitir exportación hacia:

- filesystem remoto;
- syslog remoto;
- S3 compatible;
- Azure Blob;
- SIEM;
- almacenamiento WORM.

La auditoría fuerte requiere copia fuera del host del Probe.

### 12.9 Recuperación tras caída

Al iniciar:

1. detectar segmentos activos incompletos;
2. validar líneas completas;
3. tratar únicamente la última línea truncada;
4. registrar el evento de recuperación;
5. cerrar y sellar el segmento recuperado;
6. iniciar uno nuevo.

Nunca sobrescribir silenciosamente evidencia previa.

---

## 13. Fallos de auditoría

Debe existir comportamiento configurable:

```text
fail_open
fail_closed
```

Recomendación:

- metadata ordinaria: `fail_open`, dejando registro operacional del fallo;
- usuarios, roles, memberships, grants o respuestas completas: `fail_closed`.

Ejemplo:

```yaml
audit:
  on_write_failure:
    default: continue
    sensitive_capabilities: reject
```

---

## 14. Observabilidad

RL Probe puede exponer métricas propias compatibles con Prometheus, pero esto es independiente de la API de metadata.

Métricas sugeridas:

```text
rl_probe_requests_total
rl_probe_request_duration_seconds
rl_probe_auth_failures_total
rl_probe_policy_denials_total
rl_probe_target_query_failures_total
rl_probe_audit_write_failures_total
rl_probe_audit_segments_total
rl_probe_audit_export_failures_total
```

No incluir nombres de usuarios, secretos ni valores de alta cardinalidad en labels.

---

## 15. Rendimiento y límites

La V1 debe incluir límites configurables:

- máximo de request body;
- timeout HTTP;
- timeout por target;
- máximo de concurrencia global;
- máximo de concurrencia por target;
- máximo de registros por respuesta;
- máximo de tamaño de respuesta;
- rate limit por cliente;
- cancelación por contexto;
- streaming o paginación cuando el volumen lo requiera.

No cargar inventarios grandes completamente en memoria si puede evitarse.

---

## 16. Compatibilidad y protocolo

Toda respuesta debe incluir:

```text
api_version
probe_version
request_id
probe_id
```

El contrato debe ser versionado desde el inicio:

```text
/v1/...
```

Los cambios incompatibles requieren una nueva versión de API.

---

## 17. Pruebas mínimas

### 17.1 Unitarias

- carga y validación de configuración;
- canonicalización de firma;
- validación HMAC;
- timestamp y nonce;
- evaluación de scope;
- evaluación de capabilities;
- redacción de secretos;
- rotación y sellado de segmentos;
- encadenamiento de hashes;
- validación de manifiestos;
- normalización de errores.

### 17.2 Integración

- conexión real o containerizada por motor;
- credencial con permisos parciales;
- consulta permitida;
- consulta parcialmente permitida;
- consulta denegada;
- caída de target;
- timeout;
- recuperación de audit log truncado;
- exportación y verificación de segmentos.

### 17.3 Seguridad

- firma inválida;
- nonce repetido;
- timestamp vencido;
- IP no permitida;
- target inexistente;
- capability deshabilitada;
- intento de SQL arbitrario;
- secretos ausentes en logs;
- path traversal en archivos de respuesta;
- request body excesivo.

---

## 18. Fases de implementación

### Fase 0 — Diseño y bootstrap

- crear estructura del proyecto Go;
- definir convenciones;
- implementar carga de configuración;
- implementar comando `config validate`;
- definir tipos de dominio y errores comunes;
- no conectar aún a motores.

### Fase 1 — Servidor seguro mínimo

- HTTP server;
- health checks;
- TLS;
- allowlist IP/CIDR;
- autenticación HMAC;
- timestamp y nonce;
- request ID;
- límites de request;
- logs operacionales.

### Fase 2 — Política local

- targets;
- scopes;
- capabilities;
- respuestas permitidas, parciales y denegadas;
- tests completos de autorización.

### Fase 3 — Auditoría base

- audit log JSONL;
- redacción;
- modos `none`, `metadata`, `full`;
- almacenamiento opcional de respuestas;
- comportamiento ante fallos.

### Fase 4 — Audit Archive

- segmentación;
- compresión;
- manifiestos;
- SHA-256;
- cadena de hashes;
- firma separada;
- recuperación tras caída;
- verificación local.

### Fase 5 — Primer conector PostgreSQL

- conexión segura;
- metadata;
- estructuras;
- campos;
- constraints;
- indexes;
- statistics;
- users, roles, memberships y grants según política;
- tests de integración.

### Fase 6 — Integración con RL Catalog

- contrato API estable;
- registro del Probe en RL;
- clave única por Probe;
- consumo de respuestas parciales;
- persistencia del estado y última comunicación;
- no mezclar todavía lógica específica de Probe dentro del dominio existente sin diseño aprobado.

### Fase 7 — Otros motores

- SQL Server;
- Oracle;
- normalización de diferencias;
- documentación específica por motor.

### Fase 8 — Exportación de auditoría

- filesystem remoto;
- syslog o destino externo inicial;
- estados `EXPORTED` y `VERIFIED`;
- política segura de retención.

---

## 19. Fuera de alcance de V1

No implementar sin una decisión explícita:

- administración remota de bases de datos;
- escritura sobre fuentes;
- ejecución de SQL libre;
- agente autoactualizable;
- descubrimiento automático de toda la red;
- instalación automática en hosts remotos;
- workflow de aprobación;
- secretos centralizados obligatorios;
- PKI completa o mTLS obligatorio;
- alta disponibilidad del Probe;
- clustering;
- almacenamiento distribuido;
- UI web propia;
- sistema de plugins dinámicos descargables;
- captura continua de cambios de datos;
- CDC;
- proxy de consultas de usuarios finales.

---

## 20. Reglas para asistentes de IA

Antes de implementar cualquier tarea:

1. leer este archivo completo;
2. identificar la fase activa;
3. revisar únicamente los archivos relacionados;
4. no ampliar el scope sin aprobación;
5. no mezclar funcionalidades de fases futuras;
6. no generar SQL arbitrario expuesto a RL;
7. mantener V1 estrictamente de solo lectura;
8. preservar la política local como autoridad final;
9. no registrar secretos;
10. mantener auditoría y logs operacionales separados;
11. no debilitar defaults de seguridad para simplificar pruebas;
12. no usar Git salvo instrucción explícita;
13. no modificar `rl-catalog` desde este repositorio;
14. documentar decisiones nuevas en este archivo antes de implementarlas cuando cambien el alcance.

Si una decisión no está definida aquí, no debe asumirse como aprobada.

---

## 21. Criterios de aceptación de V1

La V1 puede considerarse funcional cuando:

- el Probe inicia con configuración validada;
- expone HTTPS en un puerto configurable;
- acepta únicamente IPs autorizadas;
- autentica solicitudes mediante HMAC;
- bloquea replay por timestamp y nonce;
- aplica scope y capabilities locales;
- implementa al menos PostgreSQL;
- no acepta SQL arbitrario;
- usa credenciales de solo lectura;
- registra todas las consultas;
- redacta secretos;
- puede guardar opcionalmente respuestas;
- rota, sella y encadena segmentos de auditoría;
- verifica la integridad de los segmentos;
- recupera correctamente un log activo tras una caída;
- responde a RL indicando resultados parciales o denegados;
- cuenta con pruebas unitarias, integración y seguridad suficientes.

---

## 22. Estado de decisiones técnicas (V1)

Seguimiento de las 13 decisiones originales de diseño frente al estado real implementado en el código fuente:

1. **Formato exacto del contrato JSON entre RL y Probe — `[Implementado en V1]`:**
   - Contrato declarativo `/v1/*` (`/v1/health/live`, `/v1/health/ready`, `/v1/targets`, `/v1/settings`, `/v1/query`, `/v1/users`, `/v1/logs`, `/v1/targets/{id}/metrics`) con sobre canónico §16 (`api_version`, `probe_version`, `request_id`, `probe_id`), decodificación estricta (`DisallowUnknownFields`), validación estricta de fechas (`YYYYMMDD`) y errores normalizados (`code`, `message` sin exponer errores internos del driver). Compatible con `rl-catalog/core/utils/probe_client.py`.
2. **Método de aprovisionamiento inicial de la clave — `[Implementado en V1]`:**
   - Aprovisionamiento vía `secret_file` / `secret_env` (HMAC-SHA256) y `public_key_file` / `public_key_env` (Ed25519) configurados en YAML multi-llave (`security.authentication.keys`), sin secretos en código ni en respuestas HTTP.
3. **Almacenamiento de nonces y ventana de replay — `[Implementado en V1]`:**
   - Protección anti-replay en memoria (`internal/auth/replay.go`) con ventana configurable (`max_clock_skew_seconds`) y limpieza automática de nonces expirados.
4. **Librería de configuración YAML — `[Implementado en V1]`:**
   - `gopkg.in/yaml.v3` con parseo estricto (`KnownFields(true)`), resolución de variables de entorno por target y validación previa al arranque (`internal/config`).
5. **Router HTTP — `[Implementado en V1]`:**
   - Router estándar `net/http.ServeMux` (`internal/server/server.go`) sin dependencias externas de framework HTTP, envuelto por `SecurityMiddleware` (allowlist CIDR, firma HMAC/Ed25519 y anti-replay).
6. **Estrategia de migraciones de configuración — `[Pendiente]`:**
   - Aún no se define versionado automático de esquema YAML entre versiones mayores; actualmente se valida de forma estricta al inicio.
7. **Formato definitivo de principal, role y grant normalizado — `[Parcial / En evolución]`:**
   - Los 5 conectores implementados en modo Read-Only (`postgresql`, `mysql`, `sqlserver`, `oracle`, `mongodb`) exponen el modelo normalizado `connectors.User` vía `POST /v1/users`; la expansión granular de `roles`, `memberships` y `grants` independientes queda para iteraciones posteriores.
8. **Límites de paginación y streaming — `[Pendiente]`:**
   - Las consultas de catálogo usan estadísticas del motor (sin `SELECT COUNT(*)`), pero la paginación/streaming por lotes para bases de datos con miles de tablas y los límites de rate-limit/concurrencia global permanecen abiertos.
9. **Primer destino externo de auditoría — `[Pendiente]`:**
   - La auditoría opera localmente (archivos diarios encadenados por SHA-256 con shadow log en `internal/audit` y segmentos sellados con manifiestos HMAC-SHA256 + recuperación tras caída en `internal/archive`). La exportación hacia destino externo (S3, SIEM, syslog o filesystem remoto) pertenece a Fase 8.
10. **Retención predeterminada — `[Parcial / En evolución]`:**
    - Las métricas locales de observabilidad (`internal/observability`, poller de disponibilidad/latencia en JSONL con `GET /v1/targets/{id}/metrics` y `PUT /v1/targets/{id}/monitoring`) implementan limpieza por `retention_days` con sincronización `RWMutex`. La política de retención y borrado controlado de segmentos sellados de auditoría permanece abierta para Fase 8.
11. **Firma HMAC o Ed25519 para segmentos desde la primera release — `[Implementado en V1]`:**
    - Los segmentos sellados en `internal/archive/segment.go` firman sus manifiestos con `hmac-sha256` encadenando `previous_segment_hash` y `content_sha256`. La autenticación HTTP soporta tanto `hmac-sha256` como `ed25519`.
12. **Política exacta de `fail_open` y `fail_closed` por capability — `[Parcial / En evolución]`:**
    - `audit.failure_mode` (`fail_open` / `fail_closed`) se aplica de forma global en `internal/audit/logger.go` (propagación síncrona de `AUDIT_WRITE_ERROR` en modo `fail_closed`) y es respetado por `POST /v1/query` y `POST /v1/users` antes de emitir respuestas. La granularidad diferenciada por capability (`default` vs `sensitive_capabilities`) queda abierta.
13. **Compatibilidad mínima de versiones entre RL y Probe — `[Pendiente]`:**
    - Se publica `api_version: "v1"` y `probe_version: "1.0.0"` en todas las respuestas para habilitar negociación y chequeo de compatibilidad; la matriz formal de compatibilidad mínima queda pendiente de cierre de release V1.

### Estado verificado de cobertura y pruebas
- Suite automatizada de pruebas unitarias, de contrato y de seguridad en `internal/api`, `internal/archive`, `internal/audit`, `internal/auth`, `internal/config`, `internal/connectors/{mongodb,mysql,oracle,postgresql,sqlserver}`, `internal/observability`, `internal/policy` e `internal/server` (verificable con `go vet ./...` y `go test ./...`).

Las decisiones marcadas como `[Pendiente]` o `[Parcial / En evolución]` siguen abiertas y no deben asumirse como cerradas sin actualización explícita de este documento.

---

### Expansión del Catálogo de Conectores Read-Only V1 — `[En progreso — BETA]`
Para ofrecer una cobertura amplia de metadatos Read-Only en RL Catalog, se incorporan de forma incremental conectores modulares por familia tecnológica (manteniendo el contrato común `connectors.Connector`, cero ejecución de SQL/comandos mutantes y estado `beta` por defecto hasta su verificación en vivo contra Docker o emulador local):

- **Observabilidad y Telemetría:** `loki`, `tempo`, `jaeger`, `alertmanager`, `graphite`, `influxdb`, `mimir`, `pyroscope`.
- **Bases de datos y Warehouses:** `cockroach`, `timescale`, `greenplum`, `doris`, `starrocks`, `singlestore`, `druid`, `pinot`, `questdb`, `dremio`, `databend`, `unitycatalog`, `hive`, `athena`, `glue`, `db2`, `teradata`, `vertica`, `exasol`, `saphana`, `couchbase`, `bigtable`, `salesforce`.
- **BI y Dashboards:** `redash`, `lightdash`, `rill`, `qliksense`, `qlikcloud`, `quicksight`, `mode`, `domo`, `microstrategy`, `sigma`, `hex`, `omni`, `ssrs`.
- **Pipelines, Search, Messaging, Metadata, ML y Drives:** `dagster`, `airbyte`, `nifi`, `flink`, `kafkaconnect`, `openlineage`, `fivetran`, `dbtcloud`, `solr`, `kinesis`, `pubsub`, `atlas`, `amundsen`, `purview`, `alation`, `sagemaker`, `sftp`, `googledrive`.
