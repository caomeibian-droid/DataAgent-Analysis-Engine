import com.sun.tools.attach.VirtualMachine;
public class AttachBackup { public static void main(String[] a)throws Exception {var vm=VirtualMachine.attach(a[0]);try{vm.loadAgent(a[1],a[2]);}finally{vm.detach();}} }
