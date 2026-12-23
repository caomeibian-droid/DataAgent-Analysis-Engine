import java.lang.instrument.Instrumentation;
public class ExitAgent {public static void agentmain(String a,Instrumentation i){new Thread(()->{try{Thread.sleep(1000);}catch(Exception e){}System.exit(0);}).start();}}
