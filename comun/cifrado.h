#ifndef CIFRADO_H
#define CIFRADO_H

// funciones de cifrado comunes para Central, Monitor y Engine (#25)
// AES-256-GCM, el resultado es base64( IV 12 bytes | cifrado | etiqueta 16 bytes )

#define CLAVE_BYTES 32     // AES-256 => clave de 32 bytes
#define IV_BYTES 12        // tamaño de IV recomendado para GCM
#define ETIQUETA_BYTES 16  // etiqueta de autenticación de GCM

// bytes aleatorios seguros (claves, IV). 0 = ok, -1 = error
int generar_aleatorio(unsigned char *buf, int n);

// base64 para mandar bytes como texto por sockets y Kafka, devuelven la longitud o -1
int base64_codificar(const unsigned char *datos, int n, char *salida, int tam_salida);
int base64_decodificar(const char *texto, unsigned char *salida, int tam_salida);

// cifra con la clave de la estación; el id_ws va como AAD (no se cifra pero si lo cambian se rechaza)
int cifrar(const unsigned char clave[CLAVE_BYTES], const char *id_ws, const char *texto,
           char *salida, int tam_salida);

// descifra y comprueba la etiqueta; -1 si la clave no es, lo han tocado o el id_ws no coincide
int descifrar(const unsigned char clave[CLAVE_BYTES], const char *id_ws, const char *base64,
              char *salida, int tam_salida);

// clave de 32 bytes sacada del token del Registry (sha-256), solo para la autenticación con Central
void clave_de_token(const char *token, unsigned char clave[CLAVE_BYTES]);

#endif
