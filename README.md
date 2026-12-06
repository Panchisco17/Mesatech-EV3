# MesaTech Cloud — EP3: seguimiento operativo con Apache Kafka

Extensión de la EP1 y EP2 (React + MSAL + Microsoft Entra ID → AWS API Gateway → BFF → Catálogo / Solicitudes,
RabbitMQ, un Amazon RDS MySQL exclusivo por microservicio) con tres eventos **Apache Kafka**.

- **Asignatura:** DSY1107 · Desarrollo Cloud Native I (Sección `003V`)
- **Docente:** Paulo Berríos
- **Integrantes:** Francisco Olivares · Matías Vergara · Matías Muñoz
- **Fecha:** 5 de diciembre de 2026
- **Entorno:** AWS Academy Learner Lab · Región `us-east-1` (`vpc-0ed6c9fc091fa348e`)

## 1. Arquitectura y responsables

| Componente | EC2 | Instance ID | Puerto | IP Privada | IP Pública / EIP | Notas |
|---|---|---|---|---|---|---|
| React (nginx, HTTPS) | `ec2-react` | `i-09633179413b729a2` | 80 / 443 | `172.31.24.193` | `34.206.213.181` (EIP) | MSAL + Entra ID (cert. autofirmado) |
| BFF | `ec2-bff` | `i-05bc94d9ec9b8082e` | 8080 | VPC privada | `3.226.229.26` (EIP) | Spring Security, 2da validación JWT y RBAC |
| Catálogo (`ms1`) | `ec2-catalogo` | `i-016e9c1b3776f19e2` | 8082 | `172.31.28.176` | `52.0.134.131` (EIP) | **Propietario de `rds-catalogo`** (`mesatech_catalog`) |
| Solicitudes (`ms2`) | `ec2-solicitudes` | `i-039d2d0a64e4188bd` | 8081 | `172.31.31.76` | Dinámica *(límite 5 EIP)* | **Propietario de `rds-solicitudes`** (`mesatech_orders`) |
| RabbitMQ | `ec2-rabbitmq` | `i-02e2cf01e519d0cba` | 5672 / 15672 | `172.31.20.150` | `3.89.78.131` (EIP) | `rabbitmq:3.13.7` (Erlang `26.2.5.16`), vhost `mesatech` |
| Kafka + ZK + UI | `ec2-kafka` | `i-009c6bbfface70de3` | 9092 / 8080 | `172.31.26.141` | `44.217.172.86` (EIP) | `cp-kafka:7.9.0` + `kafka-ui:v0.7.2`, 1 broker |

- **RDS Catálogo:** `rds-catalogo.cxpo3pbysxs9.us-east-1.rds.amazonaws.com:3306` (`db.t4g.micro`, 20 GB, sin acceso público).
- **RDS Solicitudes:** `rds-solicitudes.cxpo3pbysxs9.us-east-1.rds.amazonaws.com:3306` (`db.t4g.micro`, 20 GB, sin acceso público).
- **API Gateway (`MesaTech-API`, `kxwe1ubjd7`):** `https://kxwe1ubjd7.execute-api.us-east-1.amazonaws.com/desarrollo` (**18 rutas** `v1` y `v2` protegidas con JWT Authorizer de Entra ID).

Versiones: Ubuntu 24.04 LTS, Java 17 (`17.0.21.1`), Spring Boot 4.0.8, MySQL 8.0 en RDS (20 GB), Docker Compose en RabbitMQ y Kafka.
Cada servicio escribe **solo** en su propio RDS. Todas las credenciales están externalizadas mediante variables de entorno (`secrets.env` / `/etc/mesatech/app.env`, excluidos del repositorio).

## 2. Tópicos, productores, consumidores y keys

Tres tópicos de negocio, **exactamente 3 particiones** cada uno, factor de replicación 1 (un broker).
La creación automática de tópicos está desactivada: se crean explícitamente (ver `deploy/mesatech-deploy.sh`).

| Hecho de negocio | Tópico | Produce (operación de negocio) | Consume y persiste | Key | Grupo de consumo |
|---|---|---|---|---|---|
| Se crea una solicitud | `solicitud.creada` | Solicitudes: `SolicitudService.crearSolicitud` | Solicitudes → tabla `seguimiento_solicitud` | id de la solicitud | `solicitudes-seguimiento-grupo` |
| Cambia el estado de una solicitud | `solicitud.estado-cambiado` | Solicitudes: `SolicitudService.actualizarEstado` | Solicitudes → tabla `historial_estado` | id de la solicitud | `solicitudes-historial-grupo` |
| Cambia el nombre de una prioridad | `prioridad.nombre-cambiado` | Catálogo: `PrioridadService.renombrar` | Catálogo → tabla `revision_prioridad` | id de la prioridad | `catalogo-revision-prioridad-grupo` |

### Por qué estas decisiones (necesidades de cada usuario)

- **Operador de soporte:** `seguimiento_solicitud.atencion` dice PREFERENTE o NORMAL, y `historial_estado.resultado`
  dice SALIO_DE_ATENCION o CONTINUA_EN_SEGUIMIENTO, con estado anterior y nuevo. Ambos en RDS Solicitudes, donde
  ya están las solicitudes.
- **Responsable del catálogo:** `revision_prioridad.resultado` distingue REQUIERE_REVISION de CORRECCION_DE_FORMATO,
  en RDS Catálogo, que es el dueño de las prioridades.
- **Equipo de producción:** cada operación genera una línea JSON en `logs/operacion.jsonl` con `eventId`, tópico,
  partición, offset y resultado; el `eventId` también está en la fila de RDS (columna `event_id`, única).
- **Un tópico por hecho, no por prioridad:** la pauta pide un tópico por hecho de negocio y tres particiones; la
  prioridad alta se distingue por la regla del consumidor y se guarda en RDS.
- **Cada servicio consume sus propios eventos:** así cada uno escribe solo en su RDS, y Kafka desacopla la operación
  HTTP (rápida) del procesamiento (puede atrasarse sin afectar a React).
- **Key = id de la entidad:** Kafka calcula `hash(key)` para elegir partición. Todos los eventos de una misma
  solicitud (o prioridad) caen en la misma partición y se leen en orden; entidades distintas se reparten entre las
  tres particiones.
- **Concurrencia 3 por tópico:** hay 3 particiones; tres hilos del mismo grupo leen una partición cada uno. Más de
  3 hilos quedarían ociosos.
- **Idempotencia:** `event_id` es único en cada tabla; un evento repetido se registra como DUPLICADO_IGNORADO.

## 3. Contratos JSON y validación

Un DTO por tópico (`dto/…Event.java`). El listener recibe el DTO tipado y lo valida con Bean Validation
(`spring-boot-starter-validation`) **antes** de aplicar la regla. Si es inválido: se registra
RECHAZADO_VALIDACION con `campo` y `motivo`, no se escribe nada en RDS, el offset avanza y el siguiente evento
válido con la misma key se procesa.

| Campo | Anotaciones | Justificación |
|---|---|---|
| `eventId` | `@NotBlank`, `@Pattern` UUID | Identifica el evento en logs y RDS; debe ser trazable |
| `fechaEvento` | `@NotBlank`, `@Pattern` ISO-8601 UTC | Momento de la operación; texto para no depender de módulos de fecha de Jackson |
| `solicitudId` / `prioridadId` | `@NotNull`, `@Positive` | Entidad afectada; un id no puede ser nulo, cero ni negativo |
| `categoria` | `@NotBlank`, `@Size(max=100)` | Texto libre acotado al largo de la columna |
| `prioridad` | `@NotBlank`, `@Pattern(ALTA\|MEDIA\|BAJA)` | Valores de negocio cerrados; define la atención preferente |
| `usuarioSolicitante` | `@NotBlank`, `@Size(max=150)` | Dato obligatorio; **nunca se escribe en los logs** |
| `estadoAnterior` / `estadoNuevo` | `@NotBlank`, `@Pattern` (CREADA, ASIGNADA, EN_PROCESO, RESUELTA, CERRADA) | Estados del flujo de la aplicación |
| `nombreAnterior` / `nombreNuevo` | `@NotBlank`, `@Size(max=30)`, `@Pattern` letras, dígitos, espacio, `-`, `_` | Admite espacios y mayúsculas para que una corrección de formato sea un evento válido; rechaza símbolos |

Seis archivos JSON de autoría del equipo en `kafka/eventos/` (válido e inválido por tópico). Cada inválido es JSON
bien formado con **un** valor que infringe el contrato:

| Tópico | Archivo inválido | Valor que infringe |
|---|---|---|
| `solicitud.creada` | `solicitud.creada.invalido.json` | `prioridad: "URGENTE"` |
| `solicitud.estado-cambiado` | `solicitud.estado-cambiado.invalido.json` | `estadoNuevo: "TERMINADA"` |
| `prioridad.nombre-cambiado` | `prioridad.nombre-cambiado.invalido.json` | `nombreNuevo: "Normal<script>"` |

## 4. Reglas de negocio (en los `service`)

- `SeguimientoService.registrarCreacion`: `prioridad == ALTA` → `PREFERENTE`; cualquier otra válida → `NORMAL`.
- `SeguimientoService.registrarCambioEstado`: `estadoNuevo` RESUELTA o CERRADA → `SALIO_DE_ATENCION`; otro cambio
  válido → `CONTINUA_EN_SEGUIMIENTO`. Se guardan estado anterior y nuevo.
- `PrioridadService.registrarRevision`: se quitan espacios y se pasa a minúsculas; si anterior y nuevo quedan
  iguales → `CORRECCION_DE_FORMATO`; si no → `REQUIERE_REVISION`.

## 5. Reintentos y rechazos

| Situación | Estrategia | Destino |
|---|---|---|
| Fallo transitorio (RDS caído, etc.) | `DefaultErrorHandler` + `FixedBackOff`: 3 reintentos, 1 s entre cada uno | Si se agotan: log `FALLO_TRANSITORIO_AGOTADO` y se avanza al siguiente offset |
| JSON ilegible o tipos incompatibles | Sin reintento (`ErrorHandlingDeserializer`) | Log `RECHAZADO_DESERIALIZACION`, campo `payload` |
| Valor que infringe el contrato | Sin reintento, sin excepción | Log `RECHAZADO_VALIDACION` con `campo` y `motivo` |
| Kafka caído al producir | `max.block.ms=5000`; la operación de negocio ya se guardó | Log `ENVIO_FALLIDO` en el servicio productor |

No hay tópico de errores auxiliar: el destino del rechazo es el log operativo.

## 6. Log operativo

Una línea JSON por evento en `/opt/app/logs/operacion.jsonl` de cada EC2 (también sale por consola). Campos:
`fechaUtc`, `nivel`, `servicio`, `grupo`, `topico`, `particion`, `offset`, `key`, `eventId`, `resultado`,
y `campo`/`motivo` en los rechazos. El éxito se registra **después** de guardar en RDS; el productor registra
`ENVIO_CONFIRMADO` o `ENVIO_FALLIDO`. No se registran tokens, claves ni datos personales (ni el correo del usuario).

Buscar un evento por `eventId` (en la EC2 del servicio):

```bash
kafka/scripts/buscar-evento.sh <eventId>        # o: grep <eventId> /opt/app/logs/operacion.jsonl
```

Y su efecto en RDS (conectado desde la EC2 del servicio al RDS correspondiente):

```sql
SELECT * FROM seguimiento_solicitud WHERE event_id = '<eventId>';   -- RDS Solicitudes
SELECT * FROM historial_estado      WHERE event_id = '<eventId>';   -- RDS Solicitudes
SELECT * FROM revision_prioridad    WHERE event_id = '<eventId>';   -- RDS Catálogo
```

## 7. Cómo reproducirlo

1. **Infraestructura:** en CloudShell, `deploy/mesatech-deploy.sh up` (ver `deploy/config.env.example`). Crea las 6 EC2,
   los 2 RDS, el API Gateway y los tres tópicos con 3 particiones. El repo se clona desde este mismo GitHub.
2. **Azure:** registrar la URI de React en MesaTech-Frontend (SPA) y asignar el rol Administrador al usuario.
3. **Rutas nuevas** (BFF y API Gateway): `GET /api/v1/prioridades` y `PUT /api/v1/prioridades/{id}`
   (cuerpo `{"nombre": "Urgente"}`, solo rol ADMINISTRADOR).
4. **Scripts de apoyo** (`kafka/scripts/`, se ejecutan en `ec2-kafka` salvo indicación): `publicar-evento.sh`,
   `publicar-lote.sh`, `lag.sh`; `buscar-evento.sh` en la EC2 del servicio.

## 8. Pruebas de aceptación (ejecución real `2026-12-05`)

| # | Prueba | Entrada | Resultado esperado | Resultado obtenido | Evidencia (`eventId` / RDS / log) |
|---|---|---|---|---|---|
| 1 | Continuidad EP2 | 9 categorías vía React/API (`admin`) y 8 solicitudes | Categorías replicadas por RabbitMQ; solicitudes creadas | **OK** (`HTTP 200`, `9/9` categorías en `categoria` y `categoria_sync`; `Redes id=1` = `MEDIA`) | Panel RabbitMQ + `SELECT * FROM categoria_sync` |
| 2 | `v1`/`v2` y acceso sin token | `GET/PUT /api/v1/prioridades` sin JWT; `v1`/`v2` con JWT | `401` sin token; `200` con JWT válido | **OK** (`HTTP 401 {"message":"Unauthorized"}` sin JWT; **18 rutas** activas en API Gateway) | Captura API Gateway + salida `curl` |
| 3a | Creada, prioridad `ALTA` | Solicitud `id=2` (`ALTA`) | `atencion = PREFERENTE`; log `ATENCION_PREFERENTE` | **OK** (`4` eventos `PREFERENTE` en carga real) | `eventId: 74375b79-6b3b-43a5-91f5-0a888b3234a1` (`id=2`) |
| 3b | Creada, otra prioridad | Solicitud `id=4` (`BAJA`) y `id=5` (`MEDIA`) | `atencion = NORMAL` | **OK** (`5` eventos `NORMAL` en carga real) | `eventId: 3ebef774-60de-4e5c-93df-bb373c754bb3` (`id=4`) |
| 3c | Estado → `RESUELTA`/`CERRADA` | `id=3`: `EN_PROCESO → RESUELTA → CERRADA` | `SALIO_DE_ATENCION`, estado anterior y nuevo | **OK** (`5` eventos `SALIO_DE_ATENCION` en `historial_estado`) | `eventId: ad10e137-9e1a-471d-9653-fb6aef09006f` (`id=10`, P2 offset 5) |
| 3d | Estado → otro válido | `id=3`: `ASIGNADA → EN_PROCESO` | `CONTINUA_EN_SEGUIMIENTO` | **OK** (`9` eventos `CONTINUA_EN_SEGUIMIENTO`) | `eventId: 337caa4d-faec-4e56-bb30-120711e9dfa4` (`id=9`, P2 offset 4) |
| 3e | Prioridad: cambio real | `PUT /api/v1/prioridades/2` `{"nombre":"Normal"}` | `REQUIERE_REVISION` en `revision_prioridad` | **OK** (`HTTP 200`, fila `id=2` y restauración `id=3` a `MEDIA`) | `eventId: 561f4a7c-a241-4b23-b472-b3d8af3e2f52` (P2 offset 1) |
| 3f | Prioridad: solo formato | `PUT /api/v1/prioridades/2` `{"nombre":" media "}` | `CORRECCION_DE_FORMATO` | **OK** (`HTTP 200`, fila `id=1` en `revision_prioridad`) | `eventId: 3f8fdffa-a264-4ac1-817c-a6126b0eb346` (P2 offset 0) |
| 4 | Validación DTO (×3 tópicos) | JSON inválido y luego válido con **misma key** (`1001` y `2`) | `WARN RECHAZADO_VALIDACION` + campo/motivo; `0` filas RDS; válido guardado | **OK** en 3/3 tópicos (`URGENTE`, `TERMINADA`, `Normal<script>` rechazados; válidos guardados en offset `+1`) | `0c9d7e21`→`7b1e4c52` (`id=10`), `e5d2a9c4`→`a41f3b88` (`id=15`), `b7a6e3f1`→`3f8c1d65` (`id=4`) |
| 5 | Particiones y keys | Cambios sucesivos misma key; entidades distintas | Misma partición y offsets crecientes; 3 particiones activas | **OK** (`key="3"`→P2 offsets `4,5,6`; `key="4"`→P1; `key="5"`→P0 offsets `4,5`; `key="2"`→P2 offsets `0..4`) | `operacion.jsonl` + Kafka UI |
| 6 | Asignación a miembros | `kafka-consumer-groups --describe` en los 3 grupos | 3 particiones asignadas 1:1 a 3 hilos | **OK** (`STABLE`, `3` miembros por grupo, `LAG = 0`) | Captura Kafka UI (`P0:126, P1:92, P2:93 = 311`) |

Ejemplo de reconstrucción por `eventId` (`0` correos/claves/tokens en `358` líneas de `operacion.jsonl`):
- **Éxito (`solicitud.estado-cambiado`):** `337caa4d-faec-4e56-bb30-120711e9dfa4` → `ENVIO_CONFIRMADO` (`19:50:41.082Z`) + `CONTINUA_EN_SEGUIMIENTO` (`19:50:41.099Z`, `17,2 ms`, fila `id=9`).
- **Rechazo (`solicitud.creada`):** `0c9d7e21-5b64-4a3f-8e12-6f4b9a2c7d22` → `WARN RECHAZADO_VALIDACION`, `campo: "prioridad"`, `motivo: "prioridad debe ser ALTA, MEDIA o BAJA"` (`0` filas en RDS).

## 9. Incidente de consumer lag (resultados reales `2026-12-05`)

Reproducido en **`solicitud.creada`** mientras `solicitud.estado-cambiado` y `prioridad.nombre-cambiado` siguieron activos con **`LAG = 0`**, usando **2 lotes equivalentes de `N = 150` eventos** (`keys 1..150` → `P0: 60`, `P1: 45`, `P2: 45`) y `APP_KAFKA_DEMORA_MS=150` (restaurado al finalizar a `APP_KAFKA_CONCURRENCY=3` y `APP_KAFKA_DEMORA_MS=0`).

`Lag = LOG-END-OFFSET − CURRENT-OFFSET`; el total del grupo es la suma de las tres particiones.

| Concurrencia | Momento (UTC) | Partición | CURRENT-OFFSET | LOG-END-OFFSET | LAG | Total grupo / Observaciones |
|---|---|---:|---:|---:|---:|---|
| 1 | Antes `23:03:01Z` | 0 / 1 / 2 | 6 / 2 / 3 | 6 / 2 / 3 | 0 / 0 / 0 | **0** (`consumer-1` atiende las 3) |
| 1 | Durante `23:03:07Z` | 0 | 6 | 66 | **60** | **Total lag = 139** (solo avanzaba P2; otros 2 tópicos en lag `0`) |
| 1 | Durante `23:03:07Z` | 1 | 2 | 47 | **45** | Esperando en cola (`0` leídos) |
| 1 | Durante `23:03:07Z` | 2 | 14 | 48 | **34** | `+11` procesados por `consumer-1` |
| 1 | Después `23:03:37Z` | 0 / 1 / 2 | 66 / 47 / 48 | 66 / 47 / 48 | 0 / 0 / 0 | **0** · **`25,00 s`** (`6,00 msg/s`) · RDS `10 → 160` (`0` rechazos) |
| 3 | Antes `23:07:16Z` | 0 / 1 / 2 | 66 / 47 / 48 | 66 / 47 / 48 | 0 / 0 / 0 | **0** (`c-1→P0`, `c-2→P1`, `c-3→P2`) |
| 3 | Durante `23:07:22Z` | 0 | 70 | 126 | **56** | **Total lag = 138** (`+4` c/u en paralelo; otros 2 tópicos en lag `0`) |
| 3 | Durante `23:07:22Z` | 1 | 51 | 92 | **41** | `+4` procesados por `consumer-2` |
| 3 | Durante `23:07:22Z` | 2 | 52 | 93 | **41** | `+4` procesados por `consumer-3` |
| 3 | Después `23:07:35Z` | 0 / 1 / 2 | 126 / 92 / 93 | 126 / 92 / 93 | 0 / 0 / 0 | **0** · **`10,03 s`** (`14,95 msg/s`) · RDS `160 → 310` (`0` rechazos) |

**Interpretación:** Concurrencia 3 fue **`2,49×` más rápido** (`−59,9%` de tiempo). No llegó a `3,00×` porque el hash de `keys 1..150` concentró **60 mensajes en P0** (40%) frente a 45 en P1 y P2 (30% c/u), fijando el tope teórico en `150 / 60 = 2,50×`. Si el lag de una partición permanece alto, un operador debe revisar: (1) asignación de miembro y rebalanceos con `lag.sh`, (2) desbalance de keys (*hot key*), (3) reintentos / `FALLO_TRANSITORIO_AGOTADO` en `operacion.jsonl` y (4) latencia/conexiones en RDS.

## 10. Entrega

- Código fuente completo (`Backend - MesaTech/` y `Frontend - MesaTech/`) sin credenciales hardcodeadas.
- 6 archivos JSON (`kafka/eventos/`), scripts de prueba (`kafka/scripts/`) y despliegue reproducible (`deploy/mesatech-deploy.sh`).
- Log operativo real exportado (`kafka/operacion.jsonl`, 358 líneas UTC, 0 datos personales/secretos).
- Informe técnico y enlace al video demostrativo entregados por separado en la plataforma del curso.
