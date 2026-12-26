# Guía de Instalación y Configuración - RL Probe

RL Probe es un agente ligero e independiente diseñado para proveer de metadatos de forma segura a RL Catalog. Este documento detalla los pasos para instalar, configurar y ejecutar el Probe en tu infraestructura.

---

## Paso 1: Requisitos Previos

- **Go 1.21+** instalado localmente.
- Acceso a las bases de datos de origen (ej: PostgreSQL) que deseas escanear.
- (Opcional) **Docker** y **Make** para el despliegue mediante contenedores.
- (Opcional) Herramientas de generación de llaves (OpenSSH, OpenSSL).

---

## Paso 2: Generación de Llave de Seguridad

RL Probe requiere una llave para validar que las peticiones provienen legítimamente de RL Catalog. Recomendamos utilizar criptografía asimétrica (Ed25519) por seguridad.

### Generar llave con OpenSSH (Recomendado)

En Linux o macOS, puedes usar la herramienta estándar `ssh-keygen`:

```bash
ssh-keygen -t ed25519 -f rl_key -q -N ""
```
Nota: despues de -N puedes dejarlo como esta, esto generara la llave sin contraseña. En caso contrario te pedira una contraseña para la llave privada, la cual deberas recordar para usarla cuando sea necesario.

Esto generará dos archivos:
1. `rl_key`: La llave privada. **Esta llave debes entregarla o configurarla en RL Catalog**. NUNCA la compartas con el Probe.
2. `rl_key.pub`: La llave pública. **Esta es la llave que necesita el Probe**. Puedes leerla con `cat rl_key.pub`.

*(Nota: RL Probe es capaz de leer y parsear automáticamente el formato nativo `.pub` de OpenSSH).*

---

## Paso 3: Configuración del Proyecto (`config.yaml`)

RL Probe funciona gracias a una política local estricta declarada en el archivo `config.yaml`. El sistema es **fail-closed**, si la configuración está mal estructurada o falta, el probe no arrancará.

1. Clona el repositorio y ubícate en la raíz del proyecto.
2. Crea tu archivo `config.yaml` basándote en la llave generada en el Paso 2:

```yaml
probe:
  id: "mi-probe-principal"

server:
  listen_address: "0.0.0.0"
  port: 8080

security:
  allowed_sources:
    - "127.0.0.1/32"
    - "10.0.0.0/8" # IP de RL Catalog
  authentication:
    keys:
      - id: "key-ed25519-v1"
        algorithm: "ed25519"
        public_key_file: "./rl_key.pub" # <- La llave generada en el Paso 2
    max_clock_skew_seconds: 300

targets:
  - id: "pg-produccion-1"
    connector: "postgresql"
    host: "localhost"
    port: 5432
    database: "midatabase"
    scope:
      mode: "restricted"
      schemas:
        allow: ["public", "reportes"]
    capabilities:
      metadata: true
      structures: true
      fields: true
```

> [!TIP]
> Para ver el detalle completo de qué campos son **requeridos** u **opcionales**, por favor revisa la [Guía de Configuración Completa](file:///d:/ProyectoGo/rl-probe/CONFIGURATION.md).

---

## Paso 4: Instalación y Compilación

### Opción A: Compilar localmente (Windows/Linux/macOS)

1. Descarga las dependencias:
   ```bash
   go mod download
   ```
2. Compila el binario:
   ```bash
   go build -o bin/rl-probe cmd/rl-probe/main.go
   ```
   *(En Windows, puedes compilar usando `go build -o bin/rl-probe.exe cmd/rl-probe/main.go`)*

El ejecutable quedará en el directorio `bin/`.

### Opción B: Construir imagen de Docker

RL Probe cuenta con un `Dockerfile` seguro basado en Alpine para ambientes productivos:

```bash
docker build -t rl-probe:latest .
```

---

## Paso 5: Ejecución y Validación

### Validar la Configuración
Antes de iniciar, puedes probar si tu archivo YAML tiene la sintaxis y los campos correctos:

```bash
./bin/rl-probe config validate --config config.yaml
```
Debe devolver `Configuration is valid.`

### Obtener Datos de Registro para RL Catalog

Para conectar exitosamente tu Probe con la plataforma, debes registrar los parámetros exactos (como el Probe ID y las llaves válidas). Puedes extraer esta información automáticamente mediante el comando `info`:

```bash
./bin/rl-probe info --config config.yaml
```

**Salida Esperada:**
Este comando listará todos los parámetros listos para copiar y pegar en RL Catalog. Además, verificará la validez de todas las llaves configuradas (muy útil para depurar problemas de comunicación si alguna llave tiene un error de configuración):

```text
======================================================
 DATOS DE REGISTRO PARA RL PLATFORM
======================================================
Utiliza la siguiente información para registrar este
probe en la plataforma RL:

   - **Código:** probe-rl-test (Recomendado)
   - **Nombre:** Probe probe-rl-test
   - **Base URL:** http://<IP_ACCESIBLE>:8080
   - **Probe ID:** probe-rl-test
   - **Llaves Configuradas:**
       - Key ID: key-hmac-v1 | Algoritmo: hmac-sha256 | Verificación: Válida
   - **Estado:** Activo
======================================================
```

### Iniciar el Servidor HTTP

```bash
./bin/rl-probe serve --config config.yaml
```

**Salida Esperada:**
El sistema comenzará a escuchar conexiones HTTP en el puerto designado (ej. 8080).

Puedes validar si el servidor levantó correctamente ejecutando un health-check a una ruta de observabilidad (desde otra terminal):
```bash
curl -i http://localhost:8080/info
```

Respuesta esperada:
```json
{"service": "rl-probe", "version": "1.0.0", "status": "running"}
```

---

## 6. Ejecutar mediante Docker (Opcional)

Si optaste por compilar la imagen de Docker, recuerda exponer el puerto y mapear tu archivo `config.yaml` y la llave pública mediante volúmenes:

```bash
docker run -d \
  -p 8080:8080 \
  -v $(pwd)/config.yaml:/root/config.yaml \
  -v $(pwd)/rl_key.pub:/root/rl_key.pub \
  -v /var/log/rl-probe:/var/log/rl-probe \
  rl-probe:latest serve --config /root/config.yaml
```

---

## 7. Modo de Desarrollo / Depuración (Dev Mode)

Para probar la comunicación interna del nodo **sin necesidad de firmar las peticiones criptográficamente** (útil para consultas manuales vía cURL o Postman durante el desarrollo), el Probe incluye un modo `dev`.

Para activarlo, edita tu archivo `config.yaml` modificando el `mode`:

```yaml
security:
  allowed_sources:
    - "127.0.0.1/32"
  authentication:
    mode: "dev" # <- ACTIVAR MODO DEV
    keys:
      - id: "key-dev"
        algorithm: "hmac-sha256"
        secret_env: "RL_SECRET"
```

> [!WARNING]  
> **Condiciones de Seguridad:** Incluso en modo `dev`, el Probe **solamente** ignorará el requerimiento de firma si y solo si la petición proviene estrictamente de `127.0.0.1`. Si intentas acceder sin firma desde otra máquina, la petición será rechazada. **NUNCA** uses `mode: "dev"` en un ambiente productivo.
