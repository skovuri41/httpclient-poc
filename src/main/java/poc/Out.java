package poc;

/** Tiny console helpers so both clients print in the same shape. */
public final class Out {
    private Out() {}

    public static void section(String id, String title) {
        System.out.println();
        System.out.println("=".repeat(78));
        System.out.printf(" %s  (%s)%n", title, id);
        System.out.println("=".repeat(78));
    }

    public static void client(String name) {
        System.out.printf("  [%s]%n", name);
    }

    public static void info(String message) {
        System.out.println("      " + message);
    }

    // First argument split out so generic calls like info("%s", client.execute(req, handler)) infer T=String
    // instead of being matched against the varargs array.
    public static void info(String fmt, Object first, Object... rest) {
        Object[] args = new Object[rest.length + 1];
        args[0] = first;
        System.arraycopy(rest, 0, args, 1, rest.length);
        System.out.println("      " + String.format(fmt, args));
    }

    public static String oneLine(String s) {
        String flat = s.replace("\r", "").replace("\n", " | ").trim();
        return flat.length() > 140 ? flat.substring(0, 140) + "..." : flat;
    }
}
