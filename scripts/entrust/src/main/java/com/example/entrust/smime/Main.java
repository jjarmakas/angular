package com.example.entrust.smime;

import javax.mail.Authenticator;
import javax.mail.PasswordAuthentication;
import javax.mail.Session;
import javax.mail.internet.MimeMessage;
import java.io.Console;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/**
 * Sends an Entrust S/MIME encrypted email to every member of an email group.
 *
 * Usage:
 *   java -cp "target/classes;lib/enttoolkit.jar;javax.mail-1.6.2.jar" \
 *        com.example.entrust.smime.Main config.properties group@example.com "Subject" body.txt [attachment ...]
 *
 * Secrets are read from environment variables (or prompted on the console):
 *   ENTRUST_PROFILE_PASSWORD, LDAP_BIND_PASSWORD, SMTP_PASSWORD
 */
public final class Main {

    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            System.err.println("Usage: Main <config.properties> <groupEmail> <subject> <bodyFile> [attachments...]");
            System.exit(2);
        }
        Properties cfg = new Properties();
        try (InputStream in = new FileInputStream(args[0])) {
            cfg.load(in);
        }
        String groupEmail = args[1];
        String subject = args[2];
        String body = new String(Files.readAllBytes(new File(args[3]).toPath()), StandardCharsets.UTF_8);
        List<File> attachments = new ArrayList<>();
        for (int i = 4; i < args.length; i++) {
            attachments.add(new File(args[i]));
        }

        boolean failOnMissing = Boolean.parseBoolean(cfg.getProperty("recipients.failOnMissingCertificate", "true"));
        GroupSmimeMailer.AddressMode mode =
                GroupSmimeMailer.AddressMode.valueOf(cfg.getProperty("mail.addressMode", "GROUP"));

        try (EntrustSession entrust = EntrustSession.login(
                cfg.getProperty("entrust.profile"),
                secret("ENTRUST_PROFILE_PASSWORD", "Entrust profile password: "),
                cfg.getProperty("entrust.directory.host"),
                Integer.parseInt(cfg.getProperty("entrust.directory.port", "389")))) {

            String bindDn = cfg.getProperty("ldap.bindDn", "");
            char[] bindPw = bindDn.isEmpty() ? new char[0] : secret("LDAP_BIND_PASSWORD", "LDAP bind password: ");

            GroupDirectory.Resolution resolution;
            try (GroupDirectory directory = new GroupDirectory(
                    cfg.getProperty("ldap.url"), bindDn, bindPw, cfg.getProperty("ldap.searchBase"), entrust)) {
                String groupDn = directory.findGroupDn(groupEmail);
                System.out.println("Group: " + groupDn);
                resolution = directory.resolveMembers(groupDn);
            }

            for (Recipient r : resolution.recipients) {
                System.out.println("  OK      " + r.getEmail());
            }
            for (Map.Entry<String, String> f : resolution.failures.entrySet()) {
                System.out.println("  SKIPPED " + f.getKey() + " -> " + f.getValue());
            }

            if (!resolution.failures.isEmpty() && failOnMissing) {
                System.err.println("Aborting: " + resolution.failures.size()
                        + " member(s) cannot receive encrypted mail. Set "
                        + "recipients.failOnMissingCertificate=false to send to the rest.");
                System.exit(1);
            }
            if (!resolution.failures.isEmpty() && mode == GroupSmimeMailer.AddressMode.GROUP) {
                System.err.println("WARNING: the list will still deliver to the skipped members, "
                        + "but they will not be able to decrypt the message.");
            }

            GroupSmimeMailer mailer = new GroupSmimeMailer(createMailSession(cfg), entrust);
            MimeMessage message = mailer.buildEncryptedMessage(
                    cfg.getProperty("mail.from"), groupEmail, mode,
                    resolution.recipients, subject, body, attachments);
            mailer.send(message);
            System.out.println("Encrypted message sent for " + resolution.recipients.size() + " recipient(s).");
        }
    }

    private static Session createMailSession(Properties cfg) {
        Properties props = new Properties();
        props.put("mail.smtp.host", cfg.getProperty("smtp.host"));
        props.put("mail.smtp.port", cfg.getProperty("smtp.port", "587"));
        props.put("mail.smtp.starttls.enable", cfg.getProperty("smtp.starttls", "true"));
        props.put("mail.smtp.starttls.required", cfg.getProperty("smtp.starttls", "true"));

        final String user = cfg.getProperty("smtp.user", "");
        if (user.isEmpty()) {
            return Session.getInstance(props);
        }
        props.put("mail.smtp.auth", "true");
        final String password = new String(secret("SMTP_PASSWORD", "SMTP password: "));
        return Session.getInstance(props, new Authenticator() {
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
                return new PasswordAuthentication(user, password);
            }
        });
    }

    private static char[] secret(String envVar, String prompt) {
        String value = System.getenv(envVar);
        if (value != null) {
            return value.toCharArray();
        }
        Console console = System.console();
        if (console == null) {
            throw new IllegalStateException("Set " + envVar + " (no console available to prompt)");
        }
        return console.readPassword(prompt);
    }
}
