package ec.edu.uteq.distribuidas.nodo.Relojes;

public class Lamport {
    private int tiempo = 0;

    public synchronized int tick() {
        return ++tiempo;
    }

    public synchronized int update(int recibido) {
        tiempo = Math.max(tiempo, recibido) + 1;
        return tiempo;
    }

    public synchronized int getTiempo() {
        return tiempo;
    }
}
