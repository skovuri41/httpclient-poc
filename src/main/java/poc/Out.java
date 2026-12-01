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

    public static void info(String fmt, Object... args) {
        System.out.println("      " + String.format(fmt, args));
    }

    public static String oneLine(String s) {
        String flat = s.replace("\r", "").replace("\n", " | ").trim();
        return flat.length() > 140 ? flat.substring(0, 140) + "..." : flat;
    }
}
