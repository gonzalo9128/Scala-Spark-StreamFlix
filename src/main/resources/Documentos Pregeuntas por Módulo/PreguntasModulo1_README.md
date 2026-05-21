1. ● ¿Por qué usarías `reduceByKey` en lugar de `groupByKey` si tuviéramos millones de líneas de logs?**

   Usaria reduceBykey porque spark reduce los datos en cada ejecutor antes del shuffle , asi solo generan trafico los resultados ya reducidos, 
   con groupByKey primero mueve todosd los datos y luegos los agrupa, generando mas trafico de red.

2. ● ¿Qué ocurriría en memoria si usamos groupByKey con 200M de registros donde una clave concentra
   el 80% de los datos?** 

   Ese 80% serian unos 160 millones de registros, y estos irian al mismo ejecutor para agruparse, ese ejecutor tendria que meter todo en la memoria a la vez, y esto haria que petara el proceso.