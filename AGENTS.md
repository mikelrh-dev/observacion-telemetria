# Instrucciones para agentes

## Objetivo del proyecto

Reto ETHAZI: diseñar, implementar y documentar un datalake para datos de observación de telemetría, con Hive/HDFS y capas Bronze, Silver y Gold. El modelo previsto tiene tres dimensiones (`edificios`, `dispositivos`, `metricas`) y cuatro hechos (`mediciones`, `consumos`, `incidencias`, `telemetria`). Construir en este orden: catálogos → Bronze → Silver → Gold → orquestación.

## Contrato y estado

- El formato acordado para los ficheros en HDFS es CSV y JSON; no introducir Parquet sin una nueva decisión explícita.
- Las filas rechazadas van a tablas independientes con prefijo `cuarentena_`.
- Distinguir siempre entre diseño, código implementado y comportamiento verificado en el clúster. No presentar el modelo como desplegado si no se ha comprobado.
- El contrato Hive está en preparación en `openspec/changes/define-hive-data-contract/`. La propuesta no equivale todavía a una especificación aprobada.
- Algunos documentos de trabajo pueden conservar decisiones antiguas o contradictorias. Ante una discrepancia, respetar la decisión más reciente del usuario, actualizar OpenSpec y señalar qué documentación queda por alinear.

## HDFS, Hive y seguridad

- Escribir únicamente en ubicaciones autorizadas para el usuario autenticado. No escribir ni cambiar permisos en el home HDFS de otra persona.
- En el contexto actual, el usuario es `iabd-user15` y se han observado ficheros bajo `/user/iabd-user7/...`, pertenecientes a un compañero. Comprobar el acceso de lectura a esas fuentes y la ruta de escritura propia antes de crear tablas o cargar datos.
- Las notas de acceso al clúster en `docs/modelo/05-entorno/01-accesos.md` están fechadas; verificar puertos, permisos y servicios antes de basarse en ellas.
- No ejecutar escrituras remotas —crear bases, carpetas, tablas o modificar datos— sin autorización explícita.
- No revelar ni copiar credenciales desde `credencial.txt` u otros archivos sensibles a código, documentación, memoria o commits.

## Fuentes de verdad y punteros

- OpenSpec: `openspec/config.yaml`, cambios activos en `openspec/changes/` y requisitos aprobados en `openspec/specs/`.
- Índice del modelo: `docs/modelo/README.md`.
- Fuentes: `docs/modelo/01-fuentes/`.
- Entidades, claves y decisiones: `docs/modelo/02-modelo/`.
- Capas: `docs/modelo/03-capas/`.
- Calidad y verificación: `docs/modelo/04-calidad/`.
- Accesos al entorno: `docs/modelo/05-entorno/01-accesos.md`.
- `docs/teachme/` y `teachme/` son material explicativo; no prevalecen sobre decisiones acordadas y requisitos OpenSpec.

## Trazabilidad y herramientas

- Documentar requisitos, contratos y cambios de arquitectura en OpenSpec antes de implementarlos; mantener los escenarios comprobables y registrar las decisiones pendientes.
- Guardar en Engram solo decisiones, descubrimientos y lecciones de proyecto que sirvan entre sesiones. Mantenerlos breves y vinculados a sus rutas OpenSpec; Engram complementa, no sustituye, la documentación del repositorio. Nunca guardar secretos.
- Para búsquedas amplias de código o relaciones entre componentes, usar CodeGraph cuando esté disponible. Comprobar que el índice sea actual y verificar sus resultados en los archivos fuente. Para búsquedas puntuales, usar las herramientas normales del repositorio.
- Para exploraciones de solo lectura del repositorio, preferir `delegate_task` con alcance, fuentes, skills y entregable explícitos; usar `sdd-explore` cuando corresponda. No usar `ask_agent` síncrono como ruta predeterminada para investigaciones largas.
- Usar bots especialistas cuando la tarea requiera juicio de dominio, revisión experta o ayuda en una corrección concreta; no reservarlos exclusivamente para arreglos ni emplearlos por defecto para búsquedas amplias.
- `ask_agent` es síncrono: en una exploración reciente dejó de esperar a los 400 s aunque el bot terminó después. Para tareas largas, dividir el encargo o elegir una vía asíncrona. No elevar el timeout global de herramientas sin autorización, porque afecta otras llamadas.
- Para dudas sobre APIs, librerías, frameworks o servicios externos, consultar Context7 cuando esté disponible y contrastar con la documentación oficial vigente. Context7 no sustituye las fuentes de verdad del proyecto.
- Para dudas propias del proyecto, revisar primero OpenSpec y las fuentes de verdad indicadas arriba. Si sigue habiendo una decisión pendiente, señalarla y preguntar; no inventar una respuesta.
- Cargar solo las skills pertinentes para la tarea, si están disponibles:
  - Requisitos o cambios de alcance: `spec-driven-development`.
  - Implementación y pruebas de comportamiento: `test-driven-development`.
  - Errores o resultados inesperados: `systematic-debugging`.
  - Contratos y documentación de arquitectura: `documentation-and-adrs`.
  - Seguridad, permisos o datos sensibles: `security-and-hardening`.
  - Revisión de cambios: `code-review-and-quality`.
  - APIs o librerías que requieran contrastar fuentes oficiales: `source-driven-development`.
- Si Context7 o una skill pertinente no está disponible, indicarlo y continuar solo con evidencia verificable.
- Sustentar afirmaciones con evidencia. Marcar lo no comprobado como supuesto o pendiente; no inventar resultados.

## Idioma y estilo de código

- Escribir en español claro y neutral los comentarios nuevos o modificados y las descripciones de commits.
- Mantener los comentarios breves: explicar decisiones o comportamientos que no sean evidentes; no narrar el código línea por línea.
- Usar mensajes Conventional Commit breves, con el tipo habitual y una descripción en español. Ejemplo: `feat: añade tablas Silver`.
- Escribir código sencillo y legible para un estudiante de Big Data.
- Preferir nombres descriptivos, funciones pequeñas y flujo de control directo.
- Mantener los identificadores coherentes con el lenguaje y las convenciones del código existente; priorizar que sean claros antes que traducirlos mecánicamente.
- No añadir abstracciones, dependencias, capas, optimizaciones ni código que no sean necesarios para el requisito.
- Evitar trucos o construcciones compactas cuando dificulten entender el código.
- Comentar solo decisiones o comportamientos no evidentes. No comentar línea por línea ni repetir lo que el código ya expresa.
- No dejar comentarios de relleno, bloques de código comentados ni TODOs sin una tarea concreta asociada.
