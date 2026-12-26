# AGENTS.md

Este documento contiene instrucciones para asistentes de IA que colaboren en el desarrollo de RL Probe.

Toda decisión de arquitectura debe seguir este documento y el archivo `PLANNING.md`.

---

# Objetivo

Construir un servicio independiente en Go capaz de exponer metadatos de distintas tecnologías hacia RL Catalog de forma segura.

El Probe NO pertenece al mismo proceso que RL Catalog.

Debe poder desplegarse de forma independiente.

---

# Fuente de verdad

La arquitectura funcional del proyecto se encuentra en:

```
PLANNING.md
```

No modificar la arquitectura sin actualizar primero dicho documento.

---

# Restricciones

- Go estable.
- Código limpio.
- Arquitectura modular.
- Interfaces para todos los conectores.
- Sin dependencias innecesarias.
- Sin lógica duplicada.
- Sin SQL embebido fuera de los conectores.
- Toda operación debe pasar por la capa de autorización.

---

# Seguridad

Toda consulta debe validar:

1. autenticación
2. autorización
3. capacidades
4. alcance permitido

Nunca confiar únicamente en RL.

El Probe siempre tiene la decisión final.

---

# Base de datos

Todas las conexiones serán exclusivamente de lectura.

No implementar:

- CREATE
- ALTER
- DROP
- DELETE
- UPDATE
- INSERT
- GRANT
- REVOKE

La V1 es completamente Read Only.

---

# API

La API debe ser declarativa.

Nunca aceptar SQL enviado por RL.

El cliente solicita recursos.

El Probe decide cómo obtenerlos.

---

# Auditoría

Toda consulta debe quedar registrada.

La auditoría debe ser independiente del log de aplicación.

Los segmentos de auditoría deben ser inmutables una vez cerrados.

---

# Organización

Cada nuevo componente debe ubicarse en el paquete correspondiente.

Evitar paquetes gigantes.

Favorecer interfaces pequeñas.

---

# Implementación

Antes de implementar una nueva funcionalidad:

1. revisar PLANNING.md
2. verificar que pertenece al alcance de la V1
3. mantener compatibilidad con la arquitectura existente

No agregar funcionalidades fuera del alcance sin documentarlas primero.

---

# Filosofía

La simplicidad tiene prioridad.

La seguridad tiene prioridad sobre la comodidad.

La extensibilidad tiene prioridad sobre soluciones específicas para un solo motor.

El Probe nunca debe asumir que RL tiene permisos suficientes.

Siempre aplica su política local.

---

# Pruebas de Conectores (Integración Real)

Siempre que se implemente o modifique un conector y exista una imagen Docker o emulador local disponible:

1. Levantar **un único contenedor a la vez** desde `testdata/docker/docker-compose.<motor>.yml` para no saturar la RAM.
2. Ejecutar pruebas reales de integración contra el servicio en vivo (`TestLiveConnector` con `RL_LIVE_CONNECTOR=<motor>`).
3. Apagar y limpiar el contenedor (`docker compose ... down -v`) al finalizar antes de pasar al siguiente motor.

## Conectores no probados en vivo (Estado `beta`)

Si un conector **no puede ser probado contra un servicio real o emulador local** (por ejemplo, plataformas Cloud/SaaS sin emulador disponible o motores aún no verificados en vivo):

1. Debe quedar marcado en estado **`beta`** dentro de `betaConnectors` en `internal/config/validator.go`.
2. Permanecerá **desactivado por defecto** en `ConnectorFactory` para no asegurar un comportamiento no verificado en producción.
3. Solo se podrá habilitar explícitamente mediante:
   - configuración en `config.yaml`: `probe.enable_beta_connectors: true`, o
   - variables de entorno: `RL_ENABLE_BETA_CONNECTORS=true` (global) o `RL_ENABLE_CONNECTOR_<NOMBRE>=true` (por conector).