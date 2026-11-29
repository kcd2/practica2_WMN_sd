#ifndef CIFRADO_H
#define CIFRADO_H

// Funciones comunes de cifrado para Central, Monitor y Engine (#25).
// AES-256-GCM: cifra y además detecta si alguien ha tocado el mensaje (etiqueta de 16 bytes).
// Formato del resultado: base64( IV (12 bytes) | texto cifrado | etiqueta (16 bytes) )

#define CLAVE_BYTES 32     // AES-256 => clave de 32 bytes
#define IV_BYTES 12        // tamaño de IV recomendado para GCM
#define ETIQUETA_BYTES 16  // etiqueta de autenticación de GCM

// rellena buf con n bytes aleatorios seguros (claves, IV, nonces). 0 = ok, -1 = error
int generar_aleatorio(unsigned char *buf, int n);

// base64 para poder mandar bytes por sockets y Kafka como texto. Devuelven la longitud o -1
int base64_codificar(const unsigned char *datos, int n, char *salida, int tam_salida);
int base64_decodificar(const char *texto, unsigned char *salida, int tam_salida);

// cifra texto con la clave de la estación. El id_ws va como dato asociado (AAD):
// no se cifra, pero si alguien lo cambia el mensaje se rechaza. Devuelve la longitud o -1
int cifrar(const unsigned char clave[CLAVE_BYTES], const char *id_ws, const char *texto,
           char *salida, int tam_salida);

// descifra y comprueba la etiqueta. Devuelve la longitud del texto, o -1 si la clave no es
// la correcta, el mensaje se ha modificado o el id_ws no coincide (en ese caso no se usa nada)
int descifrar(const unsigned char clave[CLAVE_BYTES], const char *id_ws, const char *base64,
              char *salida, int tam_salida);

// TEMPORAL hasta la #21: la misma clave fija para todas las estaciones, solo para probar el cifrado.
// Con la #21 cada estación recibe su propia clave al autenticarse en Central y esto se quita
void clave_de_prueba(unsigned char clave[CLAVE_BYTES]);

#endif
