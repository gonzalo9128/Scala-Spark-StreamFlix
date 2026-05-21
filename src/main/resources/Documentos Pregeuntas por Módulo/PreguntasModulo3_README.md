1. ● Explicar el "Physical Plan" (enrichedDF.explain()) y señalar dónde
    aparece BroadcastHashJoin. 

    Cuando se ejecuta enrichedDF.explain() se muestra el Physical Plan donde con esta lineae "BroadcastHashJoin [cast(movie_id as bigint)], [id], Inner, BuildRight", 
    spark está usando un broadcast hash join, el buildRight es que la tabla de la derecha se envia a todos los ejecutores. Y luego con BroadcastExchange se envia a todos los ejecutores.


2. ● ¿Qué ocurriría si el 60% de los logs pertenecen a la misma película? 

    Con un join normal sería un problema porque todos los registros de esa pelicula tendrian que ir al mismo ejecutor 
    saturándolo. Pero con un broadcast join, no hay problema porque cada ejecutor tiene su propia copia completa de la tabla de las peliculas y puede hacer el join localmente sin tener
    que mover datos, por eso es tan util. 


3. ● Esta sería la tabla ordenada por horas totales de visualización.

   +--------+-------------+
   |  genre |total_minutos|
   +--------+-------------+
   |  Action|          480|
   |   Drama|          355|
   |  Horror|          320|
   |Thriller|          280|
   |  Comedy|          215|
   |  Sci-Fi|          140|
   | Romance|           85|
   +--------+-------------+