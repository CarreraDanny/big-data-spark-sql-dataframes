# Práctica 2 — DataFrames con Spark SQL

Esta carpeta contiene la Práctica 2 de Big Data, dividida en dos notebooks:

| Notebook | Contenido |
|---|---|
| `Practica 2.1 - Dataframes.ipynb` | Guía de referencia de Spark SQL: cómo crear DataFrames, transformaciones, acciones, agregaciones, UDF, SQL, joins, caché y lectura/escritura de ficheros. |
| `Practica 2.2 - Dataframes.ipynb` | Ejercicios resueltos con DataFrames: conteo de palabras del Quijote y análisis de 1 millón de tweets de las elecciones de EE. UU. de 2012. |

Archivos de apoyo:

* `test_helper.py`: clase `Test` con `assertEquals`, usada por los notebooks para validar los resultados.
* `datos/pg2000.txt`: texto de *Don Quijote de la Mancha*.
* `datos/tweets2012/cache-0.json`: 1.000.000 de tweets (≈3 GB, un JSON por línea).
* `datos/data.json`, `datos/json.json`, `datos/personas.csv`: ficheros pequeños de ejemplo del notebook 2.1.

---

## Entorno de ejecución (Anaconda)

Los notebooks se ejecutan en el entorno de Anaconda **`py311ml`** (Python 3.11 + PySpark 3.5.0):

```powershell
conda activate py311ml
```
```powershell
jupyter notebook
```

Al activar el entorno se configuran automáticamente estas variables (scripts en `anaconda3\envs\py311ml\etc\conda\activate.d\java17_activate.*`). Al desactivarlo se restauran los valores anteriores:

| Variable | Valor | Motivo |
|---|---|---|
| `JAVA_HOME` | `C:\Program Files\Java\jdk-17` | PySpark 3.5 solo funciona con Java 8/11/17; en el `PATH` aparecía primero Java 26. |
| `PYSPARK_PYTHON` | Python del entorno `py311ml` | La variable global de Windows valía `ipython`, lo que hacía fallar a los workers (`Python worker failed to connect back`). |
| `HADOOP_HOME` | `C:\hadoop` (con `bin\winutils.exe` y `bin\hadoop.dll`, Hadoop 3.3.5) | Necesario en Windows para que Spark pueda **escribir** ficheros (`df.write...`). |
| `PYSPARK_SUBMIT_ARGS` | `--driver-memory 6g pyspark-shell` | Con el valor por defecto (1 GB), Spark se quedaba sin memoria (`OutOfMemoryError`) al cachear los 3 GB de tweets. |

Notas:

* El aviso `Did not find winutils.exe` ya no aparece; los avisos `NativeCodeLoader` y `ShutdownHookManager ... NoSuchFileException` al cerrar son normales en Windows y no afectan.
* En Windows, los DataFrames creados desde listas de Python (`spark.createDataFrame([...])`) tardan unos 20 s porque Spark arranca un proceso Python por partición. No es un error.
* El monitor de Spark está en <http://localhost:4040> mientras la sesión está activa.

---

## Práctica 2.1 — Guía de Spark SQL

Notebook de referencia (no tiene ejercicios que rellenar). Recorre:

1. **SparkSession**: `SparkSession.builder.master("local[*]")...getOrCreate()` y `sc = spark.sparkContext`.
2. **Creación de DataFrames**: desde listas de tuplas, RDDs, `Row`, pandas, con esquema inferido o explícito (`StructType`/`StructField`, o cadena `"a: string, b: int"`), y desde ficheros JSON/CSV/texto.
3. **Transformaciones** (evaluación perezosa): `select`, `selectExpr`, `filter`/`where`, `orderBy`/`sort`, `distinct`, `dropDuplicates`, `withColumn`, `withColumnRenamed`, `drop`, `limit`.
4. **Operaciones con columnas** (`pyspark.sql.functions as F`): `alias`, `between`, `isNull`, `when/otherwise`, `substr`, `like`, `isin`, `explode`, `lit`, `length`.
5. **Conjuntos**: `union`, `intersect`, `subtract`.
6. **Acciones**: `show`, `collect`, `count`, `first`, `take`, `toPandas`, `columns`, `explain`.
7. **Agregaciones**: `agg`, `groupBy` + `avg/count/max/min/sum`, `pivot`.
8. **Avanzado**: UDF, SQL con `createOrReplaceTempView` + `spark.sql`, joins (`inner`, `outer`, `left_outer`, `right_outer`), `cache()`.
9. **Lectura/escritura** de ficheros y un **WordCount** completo con `explode(split(...))` + `groupBy().count()`.

> La escritura (celdas `df.write...`) falla si la carpeta de salida ya existe: hay que borrar `datos/salida*` antes de volver a ejecutarlas.

---

## Práctica 2.2 — Ejercicios resueltos

Todas las celdas `### Rellenar` están completadas siguiendo el estilo del 2.1 (`from pyspark.sql import functions as F`). El notebook completo se ejecuta en unos 2 minutos y **pasan los 14 tests**.

### Ejercicio 1 — Contar palabras (`cuentaPalabras`)

* **Parte 1:** se lee el fichero con `spark.read.text` (columna `value`), se separa cada línea en palabras con `F.split` + `F.explode`, se filtran las palabras vacías, se agrupa con `groupBy("word").count()` y se devuelven las 10 más repetidas con `orderBy(F.desc("count")).take(10)`.
  Resultado: `que` 19429, `de` 17988, `y` 15894…
* **Parte 2:** igual, pero antes se aplica `eliminaSignosPuntuacion` (quita signos, pasa a minúsculas y recorta espacios), así “Y” e “y” cuentan como la misma palabra.
  Resultado: `que` 20626, `de` 18217, `y` 18188…

### Ejercicio 2 — Histograma de repeticiones (`histogramaRepeticiones`)

Se repite el conteo de palabras limpias y después se agrupa por el número de veces (`groupBy("veces").count()`), ordenado por veces. Solo el `collect()` final sale del DataFrame.
Resultado: 11583 palabras aparecen 1 vez, 3664 aparecen 2 veces, 1860 aparecen 3 veces… Se dibuja un gráfico de barras con matplotlib de las 30 primeras frecuencias.

### Ejercicio 3 — Tweets de las elecciones de EE. UU. 2012

* **Carga:** `spark.read.json(...).cache()` → **1.000.000 tweets**. Se muestra el esquema (`printSchema`) y la primera fila (`first`).
* **Filtrado de campos:** `df` con `id`, `user.name`, `user.followers_count`, `text`, `retweet_count`, `place.country`, `entities.user_mentions`, `entities.hashtags`, `created_at`.

**Ejercicios básicos**

| Ejercicio | Cómo se resuelve | Resultado |
|---|---|---|
| Usuario con mayor longitud media de tweet (más de 100 tweets) | `F.length("text")` → `groupBy("name").agg(avg, count)` → `filter(conteo > 100)` → ordenar por media | **Cypress Gang** |
| Tweets por país | `filter(country no nulo)` → `groupBy("country").count()`, ordenado por conteo (y por nombre para desempatar Spain/Indonesia) | United States 5240, Brasil 1212, United Kingdom 386… |
| Usuarios más mencionados | `explode("user_mentions")` → `mention.name` → `groupBy().count()` | Barack Obama 13895, Nicki Minaj 9744, YouTube 5127… |

**Hashtags**

* **Más populares:** `explode("hashtags")` → `lower(tags.text)` → `groupBy("tag").count()` ordenado y **cacheado**: `obama` 30643, `usa` 30405, `tcot` 19116 (*Top Conservatives On Twitter*), `p2`, `romney`…
* **Hashtags junto a menciones:** dos `explode` en `select` separados (no se pueden usar dos en el mismo), agrupando por usuario mencionado y hashtag: `#TeamFollowBack`/`TeamFollowBack` 1487, `RCTV_CONTIGO`/`ChávezCADUCÓ`…

**Presencia de cada partido**

Con `withColumn` + `when/otherwise` + `lower(text).like(...)` se marcan las columnas `democrat` (obama, democrat) y `republican` (romney, republican, tcot); con `concat` se obtiene la combinación. Porcentajes sobre `nTweets`:

| | Porcentaje |
|---|---|
| Mencionan a demócratas | 53,25 % |
| Mencionan a republicanos | 16,63 % |
| Ninguno (`--`) | 45,01 % |
| Solo demócratas (`-Democrat`) | 38,37 % |
| Ambos (`RepublicanDemocrat`) | 14,88 % |
| Solo republicanos (`Republican-`) | 1,74 % |

**Insultos por país y partido**

Se filtran los tweets con país, se añaden las columnas `democrat`, `republican` e `insult` (fuck, idiot, stupid, retard, moron, nutjob), se quedan solo los que tienen insultos y se calcula el porcentaje de cada combinación de partidos dentro de cada país (unión con el total de insultos por país). En EE. UU. el ≈56 % de los tweets con insultos mencionan solo a los demócratas y solo el ≈3,5 % solo a los republicanos. Las conclusiones están escritas en el notebook.

### Análisis final

| Ejercicio | Cómo se resuelve | Resultado |
|---|---|---|
| 1. Día con más tweets | `substring(created_at)` para día de la semana y fecha → `groupBy().count()` → `limit(1)` | Lunes 10 de septiembre: 606285 tweets |
| 2. Uso por hora | Agrupar por fecha y hora (10 primeros); después solo el día 10 por hora → histograma con matplotlib | Pico de madrugada (≈2 h) y otro menor al mediodía |
| 3. Tweets con “win”/“lose” por partido | Columnas `democrat`, `republican` y `status` (win/lose); porcentaje sobre `nTweets` | `-Democrat` win 2,07 %, `RepublicanDemocrat` win 1,30 %, `-Democrat` lose 0,77 %… |
| 4. Usuarios con más seguidores | `groupBy("name").agg(max(followers_count))` top 10 | Barack Obama 19,5 M, CNN Breaking News, The New York Times… |
| 5. Correlación seguidores–retweets | `df.stat.corr("followers_count", "retweet_count")` | ≈ −0,0035 (prácticamente nula) |
| 6. Países con más seguidores | Agrupar por país (sin nulos) sumando seguidores y contando tweets; top 10 y últimos 10 | United States, United Kingdom, Brasil… / Sudan, Saint Vincent… |
| 7. Influencers de EE. UU. y partidos | Tweets de EE. UU. con columnas de partido, ordenados por seguidores; top 10 tweets | Los usuarios con más seguidores apenas hablan de política; cuando lo hacen mencionan sobre todo a los demócratas o a ambos |

---

## Cómo ejecutar el 2.2

1. Abrir Anaconda Prompt y ejecutar `conda activate py311ml`.
2. Ir a esta carpeta y lanzar `jupyter notebook`.
3. Abrir `Practica 2.2 - Dataframes.ipynb` y ejecutar **Kernel → Restart & Run All**.

Si Jupyter ya estaba abierto antes de configurar el entorno, hay que cerrarlo y volver a abrirlo desde `py311ml` para que tome las variables (sobre todo la memoria de 6 GB).
