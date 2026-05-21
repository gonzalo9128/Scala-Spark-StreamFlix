1. ● "Al definir el campo subscription_price, ¿por qué en un entorno
   bancario/facturación real deberías usar DecimalType en lugar de DoubleType? Muestra
   un ejemplo de código donde DoubleType pierda precisión en una suma. 

    Doubletype usa coma flotante binaria y puede perder algo de precision, por ejemplo 0.1+0.2 en double no da exactamente
    0.3 sino 0.30000000004. Esto en el tema de facturacion con el que se hacen millones de transacciones puede suponer una diferencia muy grande.
    En cambio con decimaltype, te aseguras de una precision fija y exactitud absoluta.