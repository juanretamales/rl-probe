# Auditoría Forense y Seguridad de Logs (RL Probe)

RL Probe, al ser un intermediario que provee acceso a metadatos de las bases de datos más críticas de una organización, está diseñado bajo el principio de **Zero Trust** (Confianza Cero). En un entorno empresarial donde los ataques, fugas de información y manipulaciones de bases de datos son frecuentes, el sistema de auditoría es una de las capas de seguridad más rigurosas del software.

Este documento explica las garantías forenses, el diseño inmutable y la arquitectura de los registros de RL Probe para facilitar auditorías de ciberseguridad, cumplimiento normativo (Compliance) y análisis de linaje de datos.

---

## 1. Arquitectura de Alta Disponibilidad (Cola Asíncrona)

El sistema de escritura de logs no debe afectar el rendimiento de las consultas, pero tampoco debe perder ningún evento. Por ello:

- **Canales en Memoria:** Cuando se aprueba (o rechaza) un evento, el Probe lo inyecta instantáneamente a una cola asíncrona de alta velocidad en la RAM (Channel bufferizado a 10.000 registros).
- **Escritor Dedicado:** Un `Worker` dedicado en segundo plano absorbe estos eventos y los escribe físicamente en el disco.
- **Fail Tolerante:** Si el Probe está configurado en `fail_closed` y la escritura asíncrona falla o el disco se satura, el Probe **bloqueará la consulta original**. Nadie puede extraer datos si no hay garantía de que quede rastro.

---

## 2. Inmutabilidad Matemática (Cryptographic Chaining)

La mayor vulnerabilidad de los sistemas de logs basados en archivos de texto, es que un administrador interno (Sysadmin/Root) con acceso al servidor pueda editar el archivo y borrar una línea para cubrir sus huellas. 

RL Probe soluciona esto mediante **Chaining Criptográfico (Efecto Dominó)**:

1. El formato de log es un estricto archivo CSV (separado por `;`) de 8 columnas.
2. La columna N°8 corresponde a una firma **SHA-256**.
3. **El Encadenamiento:** Para calcular la firma criptográfica del *Evento N*, el motor mezcla todos los parámetros del evento actual **y los concatena con la firma matemática del Evento N-1**.

> **Consecuencia Forense:** Es matemáticamente imposible alterar o borrar una línea sin ser detectado. Si un atacante modifica un solo carácter de un registro del pasado, la firma de esa línea cambiará. Al cambiar, la firma de la línea siguiente dejará de cuadrar, rompiendo la cadena criptográfica hacia el futuro.

---

## 3. El Shadow Ledger (Registro Sombra Desacoplado)

Otra táctica de los atacantes es borrar la carpeta entera de `logs/`. Si no hay archivo, no hay cadena que auditar.

Para mitigar esto, RL Probe implementa un **Shadow Ledger**:
Cada vez que se graba exitosamente una línea en el archivo principal (`logs/audit_YYYYMMDD.log`), el sistema graba de forma paralela en una segunda carpeta aislada (`audit_shadow/shadow_YYYYMMDD.sig`).

Este archivo sombra **solamente guarda dos columnas**:
- `EventID`
- `Signature` (El Hash SHA-256)

> **Beneficio de Seguridad:** Si alguien borra la carpeta de logs principal o intercepta las transmisiones, el archivo sombra de seguimiento sobrevive (y viceversa). Un auditor puede contrastar ambas carpetas y demostrar irrefutablemente qué eventos ocurrieron y que los datos fueron purgados maliciosamente.

---

## 4. Graceful Shutdown (Cierre Seguro sin Pérdidas)

Al usar colas en memoria (RAM) para asegurar el altísimo rendimiento de las consultas, existe el riesgo de perder logs si se apaga el servidor o si el orquestador (Kubernetes/Docker) envía una señal de muerte (SIGTERM).

El servidor de RL Probe intercepta a nivel de Sistema Operativo las llamadas de apagado (`SIGINT` y `SIGTERM`). Antes de morir, **bloquea su propia finalización**, detiene el tráfico de red, y fuerza el vaciado (*flush*) absoluto de toda la cola en memoria hacia el disco, garantizando que el archivo sombra y el archivo principal queden idénticos y completos.

---

## 5. Extracción de Métricas Seguras (`/v1/logs`)

El análisis forense requiere revisión constante. En lugar de requerir que el usuario acceda por SSH al servidor, el Probe expone el endpoint seguro `GET /v1/logs?date=YYYYMMDD`.

Este endpoint:
- Exige autenticación Bearer idéntica a la API principal.
- No utiliza cachés ni bases de datos. Abre físicamente el archivo CSV y recalcula **al vuelo** las métricas.
- Entrega contadores como: `Total de Eventos`, `Top Consumo por IP`, y `Top Consumo por Endpoint`.
- Extrae el string escapado del campo "Parameters" y lo restituye como un objeto JSON puro, para que la plataforma de monitoreo pueda integrarlo directamente en sus paneles sin realizar procesos ETL complejos.
