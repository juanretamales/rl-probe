# Roadmap de Desarrollo: RL Probe (V1)

Este documento detalla el plan de implementación para **RL Probe** en Go, dividido en múltiples sesiones de trabajo. Está diseñado para garantizar la construcción paso a paso según la arquitectura definida en `PLANNING.md`, con un enfoque riguroso en **Test-Driven Development (TDD)** y pruebas unitarias/integración.

## User Review Required

> [!IMPORTANT]
> Revisa la distribución de las sesiones y confírmame si el enfoque de TDD planteado se ajusta a lo que esperas. Una vez aprobado, podemos proceder con la ejecución (Sesión 1).

## Open Questions

> [!WARNING]
> ¿Tienes preferencia por alguna librería en particular para testing (ej: `testify`) o para la inyección de dependencias? Si no, usaré las herramientas de la biblioteca estándar de Go y librerías recomendadas y mínimas.

---

## Sesiones de Desarrollo

### Sesión 1: Diseño, Bootstrap y Configuración (Fase 0)
**Objetivo:** Establecer la base del proyecto y asegurar la correcta interpretación de la política de configuración local.

- **TDD (Tests Unitarios):**
  - Escribir tests para la carga y parseo del archivo YAML de configuración.
  - Escribir tests para la validación exhaustiva de la configuración (comprobar que faltan capacidades por defecto, no hay secretos en claro, validación de targets).
- **Implementación:**
  - Crear la estructura de directorios (`cmd/rl-probe`, `internal/config`, `internal/domain`, etc.).
  - Definir los tipos de dominio fundamentales y los errores normalizados.
  - Implementar la carga y validación de la configuración local.
  - Implementar el comando de CLI `config validate`.

### Sesión 2: Seguridad y Servidor HTTP Mínimo (Fase 1)
**Objetivo:** Asegurar que las bases de la comunicación estén blindadas antes de agregar lógica de negocio.

- **TDD (Tests Unitarios):**
  - Canonicalización de firmas de solicitud.
  - Validación HMAC y comprobaciones de `timestamp` y `nonce` para prevenir replay attacks.
  - Evaluación y filtrado de IP / CIDR (`allowlist`).
- **Implementación:**
  - Levantar el servidor HTTP(S).
  - Configurar health checks (`/health/live`, `/health/ready`).
  - Desarrollar los middlewares de autenticación y seguridad, inyectando dependencias configuradas en la Sesión 1.

### Sesión 3: Autorización y Política Local (Fase 2)
**Objetivo:** Implementar la "Seguridad local prevalente" donde RL Probe tiene la decisión final de qué devolver.

- **TDD (Tests Unitarios):**
  - Evaluar intersección de permisos: scope solicitado vs scope configurado.
  - Evaluación de capabilities (permitir, denegar, omitir).
  - Generación de respuestas parciales y denegaciones.
- **Implementación:**
  - Crear el motor de políticas (`internal/policy`).
  - Desarrollar los handlers para la API (ej: `GET /v1/targets` omitiendo secretos).
  - Conectar el middleware de seguridad con el motor de políticas.

### Sesión 4: Auditoría Base y Redacción de Secretos (Fase 3)
**Objetivo:** Asegurar la trazabilidad sin exponer información sensible en los logs.

- **TDD (Tests Unitarios):**
  - Pruebas exhaustivas del redactor de secretos (asegurar que contraseñas, tokens y connection strings no se filtren).
  - Pruebas de formateo de logs (JSONL).
  - Pruebas de comportamiento ante fallos de escritura (`fail_open` vs `fail_closed`).
- **Implementación:**
  - Desarrollar el sistema de `audit log` separado del `application log`.
  - Implementar los modos de almacenamiento (`none`, `metadata`, `full`).

### Sesión 5: Archivo Histórico de Auditoría Seguro (Fase 4)
**Objetivo:** Crear segmentos inmutables y verificables para cumplir con los requerimientos de auditoría corporativa.

- **TDD (Tests Unitarios):**
  - Lógica de rotación de segmentos y sellado.
  - Criptografía de auditoría: encadenamiento de hashes SHA-256 (el hash del segmento anterior) y validación de manifiestos.
  - Recuperación tras caída (lectura de líneas completas y descarte de línea truncada).
- **Implementación:**
  - Implementar el ciclo de vida del segmento: `ACTIVE -> CLOSED -> SEALED`.
  - Mecanismo de recuperación segura al inicio.

### Sesión 6: Contrato Común y Conector PostgreSQL (Fase 5)
**Objetivo:** Habilitar el primer motor de datos bajo un estricto principio de "Solo lectura".

- **TDD y Tests de Integración:**
  - Testear el mapeo de los errores internos del driver a los "Errores normalizados" del Probe.
  - **Integración:** Levantar un contenedor (ej. Testcontainers o entorno dockerizado).
  - Pruebas para consultar objetos: metadata, estructuras, campos, estadísticas.
  - Pruebas para asegurar que cualquier intento de ejecutar DDL/DML, o sobre un scope no permitido, falla (comportamiento de readonly).
- **Implementación:**
  - Definir la interfaz general del conector (`internal/connectors`).
  - Implementar el driver específico de `PostgreSQL`.

### Sesión 7: API Completa y Flujo de RL Catalog (Fase 6)
**Objetivo:** Unir todas las piezas en el endpoint principal de consulta.

- **TDD (Tests Unitarios e Integración):**
  - Pruebas end-to-end de un request que pase por: Servidor HTTP -> Middleware Seguridad -> Política Local -> Conector Mockeado -> Formateo Parcial -> Auditoría.
  - Control de límites (rate limits, timeouts por contexto, tamaño máximo de request body).
- **Implementación:**
  - Consolidar el endpoint `POST /v1/query`.
  - Integrar la cancelación por contexto y respuestas normalizadas hacia RL.

### Sesión 8: Exportación, Observabilidad y Futuros Conectores (Fases 7 y 8)
**Objetivo:** Cerrar los criterios de aceptación y dejar el sistema preparado para producción.

- **TDD (Tests Unitarios):**
  - Exportación de auditoría (exportar hacia filesystem simulado, rotación).
  - Registro de métricas tipo Prometheus sin exponer PII.
- **Implementación:**
  - Implementar Prometheus metrics (ej. `rl_probe_requests_total`).
  - Habilitar estados de auditoría `EXPORTED` y `VERIFIED`.
  - (Opcional, según prioridad) Iniciar esqueletos para SQL Server y Oracle.

## Verification Plan

### Test Driven Development (TDD)
- **Red:** Crear un test que exprese el comportamiento deseado pero que falle porque la funcionalidad no existe.
- **Green:** Escribir el código mínimo en Go para hacer que el test pase.
- **Refactor:** Mejorar la implementación (organización de código, legibilidad) garantizando que los tests sigan pasando.

### Comandos de Verificación (Continua)
A lo largo de cada sesión ejecutaremos repetidamente:
```bash
# Para correr todos los tests
go test ./... -v

# Para cobertura de código
go test ./... -coverprofile=coverage.out
go tool cover -html=coverage.out
```
