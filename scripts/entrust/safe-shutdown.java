Give Tomcat enough time to wait
Windows service: tomcat9.exe //US//Tomcat9 --StopTimeout=120, or set "Timeout" on the Shutdown tab of tomcat9w.exe.
systemd: TimeoutStopSec=120.
Undeploy or reload through the Manager: this runs the same lifecycle. Requests to the Manager just block until the jobs finish.
Make sure Quartz threads are not daemon threads (org.quartz.threadPool.makeThreadsDaemons=false, the default). Otherwise the JVM may exit without waiting for them.

public class MyJobServlet extends HttpServlet {
    private Scheduler scheduler;

    @Override
    public void init() throws ServletException {
        try {
            scheduler = new StdSchedulerFactory().getScheduler();
            // ... schedule JobDetail + CronTrigger as you do now ...
            scheduler.start();
        } catch (SchedulerException e) {
            throw new ServletException(e);
        }
    }

    @Override
    public void destroy() {
        try {
            if (scheduler != null && !scheduler.isShutdown()) {
                scheduler.standby();      // stop firing new triggers immediately
                scheduler.shutdown(true); // block until running jobs complete
            }
        } catch (SchedulerException e) {
            log("Error shutting down Quartz", e);
        }
    }
}
