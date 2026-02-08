import java.util.*;
import java.util.concurrent.*;

class InvalidCommandException extends RuntimeException {
    InvalidCommandException(String msg) { super(msg); }
}
class InvalidTTLException extends RuntimeException {
    InvalidTTLException() { super("TTL must be > 0"); }
}
class DatabaseStoppedException extends RuntimeException {
    DatabaseStoppedException() { super("Database is stopped"); }
}

enum CommandType {
    PUT, GET, DELETE, STOP, START, EXIT
}

class Command {
    CommandType type;
    Integer key;
    String rawValue;
    Long ttl;
}

class CommandParser {

    public Command parse(String input) {
        if (input == null || input.trim().isEmpty())
            throw new InvalidCommandException("Empty command");

        String[] t = input.trim().split("\\s+");
        Command c = new Command();

        try {
            c.type = CommandType.valueOf(t[0].toUpperCase());
        } catch (Exception e) {
            throw new InvalidCommandException("Invalid command");
        }

        switch (c.type) {
            case PUT:
                if (t.length < 3 || t.length > 4)
                    throw new InvalidCommandException("Invalid PUT syntax");
                c.key = Integer.parseInt(t[1]);
                c.rawValue = t[2];
                if (t.length == 4) {
                    long ttl = Long.parseLong(t[3]);
                    if (ttl <= 0) throw new InvalidTTLException();
                    c.ttl = ttl;
                }
                break;

            case GET:
            case DELETE:
                if (t.length != 2)
                    throw new InvalidCommandException("Invalid syntax");
                c.key = Integer.parseInt(t[1]);
                break;

            case STOP:
            case START:
            case EXIT:
                break;
        }
        return c;
    }
}

class Entry<T> {
    T value;
    long expiry;

    Entry(T value, long expiry) {
        this.value = value;
        this.expiry = expiry;
    }

    boolean expired() {
        return expiry != -1 && System.currentTimeMillis() > expiry;
    }
}

class InMemoryDB<T> {

    private final ConcurrentHashMap<Integer, Entry<T>> map = new ConcurrentHashMap<>();
    private volatile boolean running = true;

    public void put(Integer key, T value, Long ttl) {
        checkRunning();
        long exp = (ttl == null) ? -1 : System.currentTimeMillis() + ttl;
        map.put(key, new Entry<>(value, exp));
    }

    public T get(Integer key) {
        Entry<T> e = map.get(key);
        if (e == null) return null;
        if (e.expired()) {
            map.remove(key, e);
            return null;
        }
        return e.value;
    }

    public void delete(Integer key) {
        checkRunning();
        map.remove(key);
    }

    public void stop() {
        running = false;
    }

    public void start() {
        running = true;
    }

    private void checkRunning() {
        if (!running) throw new DatabaseStoppedException();
    }

    public void cleanup() {
        for (Map.Entry<Integer, Entry<T>> e : map.entrySet()) {
            if (e.getValue().expired()) {
                map.remove(e.getKey(), e.getValue());
            }
        }
    }
}

class Cleaner implements Runnable {

    private final InMemoryDB<?> db;

    Cleaner(InMemoryDB<?> db) {
        this.db = db;
    }

    public void run() {
        while (true) {
            db.cleanup();
            try {
                Thread.sleep(1000);
            } catch (InterruptedException ignored) {}
        }
    }
}

public class Main {

    public static void main(String[] args) {

        InMemoryDB<String> db = new InMemoryDB<>();
        CommandParser parser = new CommandParser();

        new Thread(new Cleaner(db)).start();

        Scanner sc = new Scanner(System.in);
        System.out.println("DB Started");

        while (true) {
            try {
                Command c = parser.parse(sc.nextLine());

                switch (c.type) {
                    case PUT:
                        db.put(c.key, c.rawValue, c.ttl);
                        System.out.println("OK");
                        break;
                    case GET:
                        System.out.println(db.get(c.key));
                        break;
                    case DELETE:
                        db.delete(c.key);
                        System.out.println("Deleted");
                        break;
                    case STOP:
                        db.stop();
                        System.out.println("DB Stopped");
                        break;
                    case START:
                        db.start();
                        System.out.println("DB Started");
                        break;
                    case EXIT:
                        System.exit(0);
                }

            } catch (Exception e) {
                System.out.println("ERROR: " + e.getMessage());
            }
        }
    }
}
