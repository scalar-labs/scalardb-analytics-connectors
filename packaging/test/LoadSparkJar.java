import com.scalar.db.analytics.connector.ConnectorLibrary;
import com.scalar.db.analytics.connector.LibrarySettings;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Loads a connector library through the Java binding of a Spark adapter jar, on the classpath
 * alone, initializes it, and prints what the shell check compares: the file opened, the library
 * version, and the names of its built-in connectors, as lines {@code <key>=<value>}.
 *
 * <p>Usage: {@code java -cp <jar> LoadSparkJar.java bundled} opens the library the jar carries for
 * the running platform, extracted into the directory of the system property {@code
 * scalardb.analytics.connector.extractDirectory}; {@code java -cp <jar> LoadSparkJar.java <file>}
 * opens that library file, with the jar's JNI library.
 */
public class LoadSparkJar {
  public static void main(String[] args) {
    ConnectorLibrary library =
        args[0].equals("bundled")
            ? ConnectorLibrary.loadBundled()
            : ConnectorLibrary.load(Paths.get(args[0]));
    if (!library.isInitialized()) {
      library.initialize(LibrarySettings.builder().build());
    }
    if (!library.isInitialized()) {
      throw new IllegalStateException("the library is not initialized after initialize()");
    }
    Object information = new Json(library.staticInformation()).value();
    Map<?, ?> document = (Map<?, ?>) information;
    List<String> names = new ArrayList<>();
    for (Object connector : (List<?>) document.get("connectors")) {
      names.add((String) ((Map<?, ?>) connector).get("name"));
    }
    Path file = library.file();
    System.out.println("file=" + file);
    System.out.println("version=" + document.get("library_version"));
    System.out.println("connectors=" + String.join(",", names));
    library.shutdown();
  }

  /** A JSON reader of what the static information holds: objects, arrays, strings, literals. */
  private static final class Json {
    private final String text;
    private int at;

    Json(String text) {
      this.text = text;
    }

    Object value() {
      skip();
      char c = text.charAt(at);
      if (c == '{') {
        Map<String, Object> object = new TreeMap<>();
        at++;
        skip();
        if (text.charAt(at) == '}') {
          at++;
          return object;
        }
        while (true) {
          skip();
          String key = string();
          skip();
          expect(':');
          object.put(key, value());
          skip();
          if (text.charAt(at++) == '}') {
            return object;
          }
        }
      }
      if (c == '[') {
        List<Object> array = new ArrayList<>();
        at++;
        skip();
        if (text.charAt(at) == ']') {
          at++;
          return array;
        }
        while (true) {
          array.add(value());
          skip();
          if (text.charAt(at++) == ']') {
            return array;
          }
        }
      }
      if (c == '"') {
        return string();
      }
      int start = at;
      while (at < text.length() && ",]} \n\r\t".indexOf(text.charAt(at)) < 0) {
        at++;
      }
      return text.substring(start, at);
    }

    private String string() {
      expect('"');
      StringBuilder builder = new StringBuilder();
      while (true) {
        char c = text.charAt(at++);
        if (c == '"') {
          return builder.toString();
        }
        if (c == '\\') {
          char escaped = text.charAt(at++);
          switch (escaped) {
            case 'u':
              builder.append((char) Integer.parseInt(text.substring(at, at + 4), 16));
              at += 4;
              break;
            case 'n':
              builder.append('\n');
              break;
            case 't':
              builder.append('\t');
              break;
            case 'r':
              builder.append('\r');
              break;
            case 'b':
              builder.append('\b');
              break;
            case 'f':
              builder.append('\f');
              break;
            default:
              builder.append(escaped);
          }
        } else {
          builder.append(c);
        }
      }
    }

    private void expect(char c) {
      if (text.charAt(at++) != c) {
        throw new IllegalArgumentException("expected " + c + " at " + (at - 1));
      }
    }

    private void skip() {
      while (at < text.length() && Character.isWhitespace(text.charAt(at))) {
        at++;
      }
    }
  }
}
