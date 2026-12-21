# Pipeline de e-commerce en Databricks con Delta Live Tables

**Pipeline que suma solo los archivos nuevos de ventas y clientes, separa los pedidos con errores y deja listas las métricas diarias y una vista única de cada cliente.**

`Databricks` · `PySpark` · `Delta Live Tables` · `Auto Loader` · `Unity Catalog`

- **Problema:** ventas, productos y clientes llegan en archivos distintos, con errores y cambios constantes.
- **Solución:** carga incremental, reglas de calidad y actualización automática de altas, cambios y bajas de clientes (CDC).
- **Resultado:** 8 tablas en 3 capas. Los pedidos sin id o con monto cero o negativo van a una tabla de cuarentena, sin frenar el pipeline.

## Diagrama del pipeline DLT

![Diagrama del pipeline DLT](assets/dlt_pipeline_graph.png)

## Problema de negocio

En e-commerce es común trabajar con datos fragmentados, inconsistentes y con latencia. El negocio necesitaba una solución que permitiera:

- **Visibilidad en tiempo real:** conocer el estado actual de clientes y ventas diarias.
- **Calidad garantizada:** evitar que montos negativos o IDs nulos impacten reportes financieros.
- **Gestión de cambios (CDC):** reflejar actualizaciones y eliminaciones de perfiles de clientes de forma eficiente.

## Objetivo del proyecto

Construir un proceso de ingeniería de datos integral que automatice la ingesta, limpieza, validación y agregación de datos de negocio, facilitando decisiones basadas en información confiable y actualizada.

## Arquitectura y componentes clave

### Capa Bronze (Ingesta)

- Ingesta incremental de archivos **JSON** y **CSV** con **Auto Loader**.
- Origen de datos en **Unity Catalog Volumes**.

### Capa Silver (Validación y limpieza)

- Aplanamiento de esquemas complejos (JSON anidado).
- Aplicación de **Expectations** para filtrar datos corruptos.
- Implementación de **SCD Tipo 1** con `APPLY CHANGES INTO` para la dimensión de clientes.

### Capa Gold (Analítica)

- Tablas agregadas con métricas de ventas.
- Integración con vista **Customer 360** para consumo analítico.

## Principales desafíos y resoluciones

| Problema encontrado | Causa raíz | Resolución técnica |
|---|---|---|
| Falla en `apply_changes` | La función no soporta acceso a campos anidados (`data.id`) | Se creó una **DLT View** intermedia para aplanar el esquema y exponer columnas de primer nivel antes del CDC. |
| Columnas duplicadas en Gold | Colisión de nombres (`customer_id`) en joins | Se cambió de comparación booleana a **equi-join** por string (`"customer_id"`), permitiendo a Spark fusionar columnas duplicadas. |
| Error de SparkContext (`sc`) | Incompatibilidad de RDDs con arquitectura Serverless | Se migró la generación de datos a `SparkSession` (`spark.createDataFrame`) para compatibilidad con entornos modernos. |
| Catalog mismatch | Escritura en un catálogo distinto al de origen | Se reconfiguró el pipeline para operar completamente en **Unity Catalog** bajo `main.default`. |

## Decisiones técnicas

### 1) Streaming vs Batch

- **Streaming (Auto Loader):** para órdenes y cambios de clientes (CDC), habilitando procesamiento incremental de nuevos archivos y menor costo operativo.
- **Batch:** para tabla de productos, al ser una dimensión de menor volumen y menor frecuencia de actualización.

### 2) Almacenamiento: Unity Catalog Volumes

Se eligió **Volumes** en lugar de DBFS root para mejorar seguridad, gobierno de datos y compatibilidad con Serverless, además de facilitar trazabilidad de archivos crudos.

### 3) Data Quality con Expectations

Reglas implementadas en Silver:

- `valid_order_id`: `order_id IS NOT NULL` (severidad: `expect_or_drop`)
- `valid_amount`: `amount > 0` (severidad: `expect_or_drop`)

Además, se diseñó una **Quarantine Table** para capturar y auditar registros que fallan validaciones sin detener el pipeline.

## Cómo correr este proyecto

1. Ejecutar el notebook de generación de datos sintéticos para crear archivos en el Volume asignado.
2. Configurar un nuevo pipeline en Delta Live Tables apuntando al archivo `my_transformation.py`.
3. Agregar en **Configuration** las siguientes llaves:
   - `source_path`: ruta al Volume de datos.
   - `environment`: `dev` o `prod`.
4. Iniciar el pipeline en modo **Advanced** (requerido para CDC y Expectations).

## Stack tecnológico

- Databricks
- Delta Live Tables (DLT)
- Unity Catalog
- Auto Loader
- PySpark

