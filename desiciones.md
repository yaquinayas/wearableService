# Decisiones de implementación

## 2026-09-30 — Consulta de datos de salud para administración

- Se implementa el contrato aprobado `GET /health-data`; no se crean endpoints separados por métrica.
- Los parámetros obligatorios son `data_type`, `from` y `to`.
- Los parámetros opcionales son `teacher_id`, `data_origin`, `time_basis`, `quality`, `limit` y `offset`.
- Un usuario con permiso de docente consulta su propio `sub`. Un administrador puede enviar `teacher_id` para limitar el alcance u omitirlo para consultar todos los docentes.
- En consultas individuales la respuesta añade `teacher_email` a nivel superior, junto con `teacher_id`, consultándolo desde `public.teachers` mediante su clave `id`.
- Se verificó en la base configurada que `public.teachers.id` es `UUID` y `public.teachers.email` es `VARCHAR`, ambos `NOT NULL`.
- La consulta mantiene intervalos semiabiertos `[from, to)`, rango máximo de 31 días, límite predeterminado de 100 y máximo de 1000.
- `record` se obtiene de `raw_payload_json`, que conserva la representación original validada durante el `UPSERT`; no se expone una copia adicional de ese JSON.
- No se modifica `docs/database/schema.sql`: la tabla `teachers` ya existe en la base indicada y no pertenece al DDL creado por este incremento.

## 2026-09-30 — Documento para el panel de administración

- Se crea `wearRequireAdmin.txt` con el contrato consumible del endpoint administrativo `GET /health-data`, sus filtros, reglas de autorización y ejemplos de respuesta.

## 2026-09-30 — CORS para el panel de administración

- El servicio permite solicitudes CORS únicamente desde el origen configurado en `CORS_ALLOWED_ORIGIN`.
- Para desarrollo local se configura `http://localhost:5173`.
- El preflight permite `GET`, `POST` y `OPTIONS`, con las cabeceras `Authorization` y `Content-Type`.
- No se utiliza un origen comodín porque los endpoints exponen datos de salud autenticados.

## 2026-09-30 — Carga administrativa global

- Se reemplaza la restricción que exigía `teacher_id` a los administradores.
- Un JWT con permiso administrativo puede ejecutar `GET /health-data` sin `teacher_id`.
- La consulta global incluye `teacher_id` y `teacher_email` dentro de cada elemento de `items` y ordena los registros desde el más reciente para soportar la carga inicial del panel.
- Las consultas limitadas a un docente conservan `teacher_id` y `teacher_email` a nivel superior por compatibilidad, y también incluyen estos campos en cada elemento.
