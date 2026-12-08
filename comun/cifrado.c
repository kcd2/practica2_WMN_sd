#include <string.h>
#include <openssl/evp.h>
#include <openssl/rand.h>
#include <openssl/crypto.h>
#include <openssl/sha.h>
#include "cifrado.h"

// usamos AES-256-GCM: es el estándar, es rápido y la etiqueta detecta si cambian el mensaje (MITM)
// DES está roto, 3DES es lento y CBC/CTR no detectan cambios

#define MAX_BYTES 4096 // máximo de un mensaje en claro, sobra para nuestras tramas

// bytes aleatorios seguros para IV y claves
int generar_aleatorio(unsigned char *buf, int n) {
    if (RAND_bytes(buf, n) != 1) {
        return -1;
    }
    return 0;
}

// pasa bytes a base64 para mandarlos como texto
int base64_codificar(const unsigned char *datos, int n, char *salida, int tam_salida) {
    if (n < 0 || tam_salida < 4 * ((n + 2) / 3) + 1) {
        return -1;
    }
    return EVP_EncodeBlock((unsigned char *)salida, datos, n); // también pone el '\0' final
}

// de base64 a bytes, devuelve la longitud o -1
int base64_decodificar(const char *texto, unsigned char *salida, int tam_salida) {
    int len = (int)strlen(texto);
    if (len == 0 || len % 4 != 0 || tam_salida < len / 4 * 3) {
        return -1;
    }
    int n = EVP_DecodeBlock(salida, (const unsigned char *)texto, len);
    if (n < 0) {
        return -1;
    }
    // EVP_DecodeBlock cuenta los '=' del relleno, así que los quito
    if (texto[len - 1] == '=') {
        n--;
    }
    if (texto[len - 2] == '=') {
        n--;
    }
    return n;
}

// cifra con AES-256-GCM, el id_ws va como AAD
int cifrar(const unsigned char clave[CLAVE_BYTES], const char *id_ws, const char *texto,
           char *salida, int tam_salida) {
    unsigned char datos[IV_BYTES + MAX_BYTES + ETIQUETA_BYTES]; // IV | cifrado | etiqueta
    unsigned char *iv = datos;
    unsigned char *cifrado = datos + IV_BYTES;
    int n_texto = (int)strlen(texto);
    int len = 0;
    int total = 0;
    int resultado = -1;

    if (n_texto > MAX_BYTES) {
        return -1;
    }
    // IV nuevo y aleatorio en cada mensaje para no repetirlo nunca con la misma clave
    if (generar_aleatorio(iv, IV_BYTES) != 0) {
        return -1;
    }
    EVP_CIPHER_CTX *ctx = EVP_CIPHER_CTX_new();
    if (ctx == NULL) {
        return -1;
    }
    if (EVP_EncryptInit_ex(ctx, EVP_aes_256_gcm(), NULL, clave, iv) == 1 &&
        EVP_EncryptUpdate(ctx, NULL, &len, (const unsigned char *)id_ws, (int)strlen(id_ws)) == 1 && // id_ws como AAD
        EVP_EncryptUpdate(ctx, cifrado, &len, (const unsigned char *)texto, n_texto) == 1) {
        total = len;
        if (EVP_EncryptFinal_ex(ctx, cifrado + total, &len) == 1) {
            total += len;
            // la etiqueta va justo detrás del texto cifrado
            if (EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG, ETIQUETA_BYTES, cifrado + total) == 1) {
                resultado = base64_codificar(datos, IV_BYTES + total + ETIQUETA_BYTES, salida, tam_salida);
            }
        }
    }
    EVP_CIPHER_CTX_free(ctx);
    return resultado;
}

// descifra y comprueba la etiqueta, -1 si algo no cuadra
int descifrar(const unsigned char clave[CLAVE_BYTES], const char *id_ws, const char *base64,
              char *salida, int tam_salida) {
    unsigned char datos[IV_BYTES + MAX_BYTES + ETIQUETA_BYTES + 3]; // +3 por el relleno de base64
    unsigned char texto[MAX_BYTES];
    int len = 0;
    int total = 0;
    int resultado = -1;

    if (tam_salida > 0) {
        salida[0] = '\0';
    }
    int n = base64_decodificar(base64, datos, sizeof(datos));
    if (n < IV_BYTES + ETIQUETA_BYTES) {
        return -1; // muy corto o no es base64, no es nuestro
    }
    int n_cifrado = n - IV_BYTES - ETIQUETA_BYTES;
    if (n_cifrado > MAX_BYTES || n_cifrado >= tam_salida) {
        return -1;
    }
    unsigned char *iv = datos;
    unsigned char *cifrado = datos + IV_BYTES;
    unsigned char *etiqueta = datos + IV_BYTES + n_cifrado;

    EVP_CIPHER_CTX *ctx = EVP_CIPHER_CTX_new();
    if (ctx == NULL) {
        return -1;
    }
    if (EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(), NULL, clave, iv) == 1 &&
        EVP_DecryptUpdate(ctx, NULL, &len, (const unsigned char *)id_ws, (int)strlen(id_ws)) == 1 &&
        EVP_DecryptUpdate(ctx, texto, &len, cifrado, n_cifrado) == 1) {
        total = len;
        // en DecryptFinal se comprueba la etiqueta, si no cuadra se descarta todo
        if (EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG, ETIQUETA_BYTES, etiqueta) == 1 &&
            EVP_DecryptFinal_ex(ctx, texto + total, &len) == 1) {
            total += len;
            memcpy(salida, texto, total);
            salida[total] = '\0';
            resultado = total;
        }
    }
    EVP_CIPHER_CTX_free(ctx);
    OPENSSL_cleanse(texto, sizeof(texto)); // borro el texto en claro de la memoria
    return resultado;
}

// saco una clave aes del token con sha-256, así el token nunca viaja por el socket
void clave_de_token(const char *token, unsigned char clave[CLAVE_BYTES]) {
    SHA256((const unsigned char *)token, strlen(token), clave); // sha-256 da 32 bytes justos
}
