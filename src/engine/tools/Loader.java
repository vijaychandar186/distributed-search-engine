package engine.tools;

import engine.flame.FlameContext;
import java.lang.reflect.*;
import java.io.*;
import java.util.*;
import java.net.*;

public class Loader {
  public static void invokeRunMethod(File jarFile, String className, FlameContext arg1, Vector<String> arg2) throws IllegalAccessException, InvocationTargetException, MalformedURLException, ClassNotFoundException, NoSuchMethodException {
    // Child-first loader: check JAR before delegating to parent, so updated job
    // classes are not shadowed by cached versions in the system classloader.
    URLClassLoader cl = new URLClassLoader(new URL[] { jarFile.toURI().toURL() }, ClassLoader.getSystemClassLoader()) {
      @Override
      protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
        synchronized (getClassLoadingLock(name)) {
          Class<?> c = findLoadedClass(name);
          if (c == null) {
            try { c = findClass(name); }
            catch (ClassNotFoundException e) { c = getParent().loadClass(name); }
          }
          if (resolve) resolveClass(c);
          return c;
        }
      }
    };
    Class<?> classToLoad = Class.forName(className, true, cl);
    Method method = classToLoad.getMethod("run", FlameContext.class, String[].class);
    method.invoke(null, new Object[] { arg1, arg2.toArray(new String[] {}) });
  }
}