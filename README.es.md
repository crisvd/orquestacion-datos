# orquestacion-datos — Orquestar el lakehouse con Dagster: particiones, backfills, reintentos que saben qué pueden arreglar, reejecuciones idempotentes, verificaciones y alertas

🇬🇧 Documentación completa en inglés: [README.md](README.md)

> Parte 2 de 3. Parte 1: [lakehouse-chile](https://github.com/crisvd/lakehouse-chile). Parte 3: [calidad-datos-contratos](https://github.com/crisvd/calidad-datos-contratos).

Cualquiera escribe un script programado. Lo que distingue un pipeline de un script son las preguntas: ¿qué pasa si corre dos veces? ¿si muere a la mitad? ¿si una fuente cae y las otras no? ¿si la fuente corrige cifras pasadas? ¿cómo cargo tres años de historia? ¿quién se entera cuando falla y qué le dicen? Este proyecto las responde con **pruebas que inyectan cada falla** en el job real (con el proyecto dbt real).

## Qué se demuestra

- **Idempotencia:** correr dos veces la misma partición no cambia nada (el almacén es idéntico).
- **Caída transitoria de la fuente:** se reintenta con espera exponencial y jitter y termina en **un solo** aterrizaje, sin duplicados.
- **Caída permanente de un indicador:** los otros ocho **se cargan igual**, el almacén **no se reconstruye con datos a medias** y al volver la fuente el reintento hace *solo lo que faltaba*.
- **Cambio de forma del payload** o **falla de una prueba dbt:** **no se reintenta** (fallaría igual) y se alerta.
- **Muerte del worker entre aterrizar y construir:** el run de recuperación no deja archivos duplicados.
- **Datos que dejan de llegar:** la verificación de **frescura** falla el run (bloqueante), y por eso alerta; el mismo dato está "fresco" al día siguiente y "viejo" a las 8 semanas.
- **Backfill de 8 años:** reproduce exactamente las 11.179 observaciones del lakehouse y concilia con los archivos crudos.
- **Alertas:** indican job, paso, partición y **causa raíz** (no el envoltorio del reintento), nunca los datos; un webhook caído no esconde la falla original.

## Lo que aprendí

Con verificaciones **no bloqueantes** el run quedaba "verde" con una verificación en rojo y **nadie se enteraba**: ahora son bloqueantes. Mi primera alerta decía `RetryRequestedFromPolicy` sin paso: era el envoltorio, no la causa. Y los tests tardaban 7,7 minutos porque cada partición arranca dbt (~8 s): ahora los pasos de backfill solo aterrizan (2 minutos en total).

## Límites honestos

Los tests ejecutan el job **en proceso**: la lógica del schedule y del sensor se evalúa, pero **no dejé el daemon de Dagster corriendo días** (ticks perdidos tras un reinicio, límites reales de backfill). **Dagster, no Airflow** (Airflow no corre nativo en Windows y consume más; no lo usé aquí). Una máquina y ~11 mil filas: se prueba el comportamiento ante fallas, no el rendimiento.

```bash
python -m unittest discover -s tests      # 19 tests
dagster dev -m orquestacion.definitions
```
