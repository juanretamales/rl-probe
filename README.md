# RL Probe

RL Probe es un servicio ligero escrito en Go que permite a RL Catalog descubrir metadatos de distintas tecnologías de forma segura.

Su objetivo es actuar como un intermediario entre RL y los sistemas que contienen información, aplicando políticas locales de seguridad antes de ejecutar cualquier consulta.

## Características

- Soporte para múltiples motores de datos.
- Configuración mediante YAML.
- Múltiples targets en un mismo proceso.
- API HTTP segura.
- Descubrimiento de metadatos.
- Arquitectura extensible mediante conectores.
- Auditoría local.
- Preparado para entornos corporativos.

## Estado

Proyecto activo enfocado exclusivamente en descubrimiento de metadatos (Read-Only).

## Principio Zero-Data / Zero-Trust (Sin `SELECT` de negocio)

Por contrato e implementación, **RL Probe no ejecuta consultas `SELECT` sobre datos de negocio ni extrae filas productivas**.
- Solo consulta catálogos de sistema / metadatos estructurales, linaje de vistas y estadísticas agregadas seguras.
- La política local (`effectiveScope`) siempre prevalece sobre cualquier instrucción remota del plano de control.
- La ejecución de consultas analíticas o consumo de datos (BI / reportes) pertenece a capas independientes de acceso gobernado (ej. un futuro *gateway* de consultas), manteniendo a `rl-probe` auditable y seguro frente a DBAs y equipos de seguridad.

## Documentación

La documentación técnica del proyecto se encuentra en:

- `PLANNING.md`: Arquitectura y diseño general.
- `CONFIGURATION.md`: Referencia de configuración del archivo YAML.
- `CONTRIBUTING.md`: Guía para desarrolladores y estándares.
- `INSTALL.md`: Instrucciones de despliegue.
- `AUDIT_FORENSICS.md`: Sistema de Seguridad, Firmas Criptográficas y Linaje de Logs.

## Licencia

Pendiente.

# Changelog

## 1.0.0

- Lanzamiento inicial.
