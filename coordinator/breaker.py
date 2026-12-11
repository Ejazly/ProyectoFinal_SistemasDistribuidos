"""Patrón Circuit Breaker, uno por nodo.

Un nodo puede estar "vivo" (manda heartbeat) pero fallar todo lo que corre
(sin memoria, disco lleno, CPU estrangulada). Sin breaker, ese nodo gastaría los
intentos de muchos trabajos. Con breaker:

  CERRADO  --(BREAKER_FALLAS fallos seguidos)-->  ABIERTO  (no recibe trabajo)
  ABIERTO  --(pasan BREAKER_ESPERA_S)---------->  MEDIO_ABIERTO (un trabajo de prueba)
  MEDIO_ABIERTO --(éxito)--> CERRADO      MEDIO_ABIERTO --(fallo)--> ABIERTO
"""

CERRADO, ABIERTO, MEDIO_ABIERTO = "cerrado", "abierto", "medio_abierto"


class Breaker:
    def __init__(self, fallas_para_abrir: int, espera_s: float):
        self.fallas_para_abrir = fallas_para_abrir
        self.espera_s = espera_s
        self.estado = CERRADO
        self.fallas = 0
        self.abierto_en = 0.0
        self.prueba_en_curso = False

    def actualizar(self, ahora) -> bool:
        """Pasa de ABIERTO a MEDIO_ABIERTO cuando ya esperó. Devuelve True si cambió."""
        if self.estado == ABIERTO and ahora - self.abierto_en >= self.espera_s:
            self.estado = MEDIO_ABIERTO
            self.prueba_en_curso = False
            return True
        return False

    def permite(self, ahora) -> bool:
        self.actualizar(ahora)
        if self.estado == CERRADO:
            return True
        if self.estado == MEDIO_ABIERTO:
            return not self.prueba_en_curso
        return False

    def al_asignar(self):
        if self.estado == MEDIO_ABIERTO:
            self.prueba_en_curso = True

    def exito(self) -> bool:
        cambio = self.estado != CERRADO
        self.estado, self.fallas, self.prueba_en_curso = CERRADO, 0, False
        return cambio

    def falla(self, ahora) -> bool:
        """Registra un fallo. Devuelve True si el breaker se abrió con este fallo."""
        self.fallas += 1
        if self.estado == MEDIO_ABIERTO or (self.estado == CERRADO and self.fallas >= self.fallas_para_abrir):
            self.estado, self.abierto_en, self.prueba_en_curso = ABIERTO, ahora, False
            return True
        return False
