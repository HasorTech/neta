import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import javax.lang.model.element.Modifier;
import javax.tools.Diagnostic;
import javax.tools.DiagnosticCollector;
import javax.tools.JavaFileObject;
import javax.tools.ToolProvider;
import com.sun.source.tree.ClassTree;
import com.sun.source.tree.CompilationUnitTree;
import com.sun.source.tree.Tree;
import com.sun.source.tree.VariableTree;
import com.sun.source.util.JavacTask;
import com.sun.source.util.SourcePositions;
import com.sun.source.util.TreeScanner;
import com.sun.source.util.Trees;

/** 用 JDK 17 解析源码，每个类型输出一行 TSV。只列声明，不判断可变性或所有权。 */
public class StateFields extends TreeScanner<Void, String> {
    private static final Set<String> BOOLEAN_TYPES = Set.of("boolean", "Boolean", "java.lang.Boolean",
            "AtomicBoolean", "java.util.concurrent.atomic.AtomicBoolean");

    private final CompilationUnitTree unit;
    private final SourcePositions     positions;

    private StateFields(CompilationUnitTree unit, SourcePositions positions) {
        this.unit = unit;
        this.positions = positions;
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 1) {
            throw new IllegalArgumentException("Usage: java StateFields.java <source directory or Java file>");
        }

        List<Path> sources;
        try (var paths = Files.walk(Path.of(args[0]))) {
            sources = paths.filter(Files::isRegularFile).filter(path -> path.toString().endsWith(".java")).sorted().toList();
        }
        if (sources.isEmpty()) {
            throw new IllegalArgumentException("No Java sources in " + args[0]);
        }

        // 只解析语法树，无需解析项目依赖。遇到语法错误时不输出残缺的清单。
        var compiler = ToolProvider.getSystemJavaCompiler();
        var diagnostics = new DiagnosticCollector<JavaFileObject>();
        try (var manager = compiler.getStandardFileManager(diagnostics, null, StandardCharsets.UTF_8)) {
            var files = manager.getJavaFileObjectsFromPaths(sources);
            var task = (JavacTask) compiler.getTask(null, manager, diagnostics, List.of("-proc:none"), null, files);
            var units = task.parse();
            for (var diagnostic : diagnostics.getDiagnostics()) {
                if (diagnostic.getKind() == Diagnostic.Kind.ERROR) {
                    throw new IllegalArgumentException(diagnostic.toString());
                }
            }

            var positions = Trees.instance(task).getSourcePositions();
            System.out.println("file\tline\ttype\tkind\tfields\tnonFinal\tbooleans");
            for (var unit : units) {
                new StateFields(unit, positions).scan(unit, "");
            }
        }
    }

    @Override
    public Void visitClass(ClassTree node, String parent) {
        long offset = this.positions.getStartPosition(this.unit, node);
        long line = this.unit.getLineMap().getLineNumber(offset);
        String name = parent + (node.getSimpleName().isEmpty() ? "anonymous@" + line : node.getSimpleName());

        // 只归入本类型直接声明的字段。局部类与匿名回调交给后续遍历单独处理。
        boolean implicitFinal = node.getKind() == Tree.Kind.INTERFACE || node.getKind() == Tree.Kind.ANNOTATION_TYPE;
        var fields = new StringJoiner(",");
        var nonFinal = new StringJoiner(",");
        var booleans = new StringJoiner(",");
        for (var member : node.getMembers()) {
            if (member instanceof VariableTree field) {
                String key = field.getName().toString();
                fields.add(key);
                if (!field.getModifiers().getFlags().contains(Modifier.FINAL) && !implicitFinal) {
                    nonFinal.add(key);
                }
                if (BOOLEAN_TYPES.contains(field.getType().toString())) {
                    booleans.add(key);
                }
            }
        }
        System.out.println(String.join("\t", this.unit.getSourceFile().getName(), Long.toString(line), name,
                node.getKind().name(), fields.toString(), nonFinal.toString(), booleans.toString()));
        return super.visitClass(node, name + ".");
    }
}
