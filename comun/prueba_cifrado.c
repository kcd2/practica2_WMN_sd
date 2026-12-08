// prueba de las funciones de cifrado (#25)
// se compila desde la raíz: gcc -Wall -o prueba_cifrado comun/prueba_cifrado.c comun/cifrado.c -lcrypto
#include <stdio.h>
#include <string.h>
#include "cifrado.h"

int fallos = 0;

// enseña si la prueba sale bien o mal y cuenta los fallos
void comprobar(const char *prueba, int ok) {
    if (ok) {
        printf("[ OK  ] %s\n", prueba);
    } else {
        printf("[FALLO] %s\n", prueba);
        fallos++;
    }
}

// lanza todas las pruebas del cifrado
int main(void) {
    unsigned char clave[CLAVE_BYTES];
    unsigned char otra_clave[CLAVE_BYTES];
    char cifrado[512];
    char cifrado2[512];
    char modificado[512];
    char descifrado[512];
    const char *mensaje = "TELEMETRIA#WS-01#5.50#120.00";

    generar_aleatorio(clave, CLAVE_BYTES);
    generar_aleatorio(otra_clave, CLAVE_BYTES);

    int n = cifrar(clave, "WS-01", mensaje, cifrado, sizeof(cifrado));
    printf("Texto:   %s\nCifrado: %s\n\n", mensaje, cifrado);

    comprobar("cifrar y descifrar devuelve el texto original",
              n > 0 && descifrar(clave, "WS-01", cifrado, descifrado, sizeof(descifrado)) >= 0 &&
              strcmp(descifrado, mensaje) == 0);

    cifrar(clave, "WS-01", mensaje, cifrado2, sizeof(cifrado2));
    comprobar("el mismo texto cifrado dos veces sale distinto (IV aleatorio)",
              strcmp(cifrado, cifrado2) != 0);

    comprobar("con otra clave no se puede descifrar",
              descifrar(otra_clave, "WS-01", cifrado, descifrado, sizeof(descifrado)) == -1);

    strcpy(modificado, cifrado);
    if (modificado[20] == 'A') {
        modificado[20] = 'B';
    } else {
        modificado[20] = 'A';
    }
    comprobar("si se cambia un caracter del base64 se rechaza",
              descifrar(clave, "WS-01", modificado, descifrado, sizeof(descifrado)) == -1);

    comprobar("si se cambia el id_ws (AAD) se rechaza",
              descifrar(clave, "WS-02", cifrado, descifrado, sizeof(descifrado)) == -1);

    comprobar("un texto que no es base64 se rechaza",
              descifrar(clave, "WS-01", "esto no es un mensaje", descifrado, sizeof(descifrado)) == -1);

    char clave_b64[64];
    unsigned char clave_vuelta[64];
    base64_codificar(clave, CLAVE_BYTES, clave_b64, sizeof(clave_b64));
    comprobar("una clave pasada a base64 y de vuelta es la misma",
              base64_decodificar(clave_b64, clave_vuelta, sizeof(clave_vuelta)) == CLAVE_BYTES &&
              memcmp(clave, clave_vuelta, CLAVE_BYTES) == 0);

    unsigned char clave_t1[CLAVE_BYTES];
    unsigned char clave_t2[CLAVE_BYTES];
    clave_de_token("token-a", clave_t1);
    clave_de_token("token-b", clave_t2);
    comprobar("dos tokens distintos dan claves distintas", memcmp(clave_t1, clave_t2, CLAVE_BYTES) != 0);

    if (fallos == 0) {
        printf("\nTodas las pruebas OK\n");
        return 0;
    }
    printf("\n%d pruebas fallan\n", fallos);
    return 1;
}
