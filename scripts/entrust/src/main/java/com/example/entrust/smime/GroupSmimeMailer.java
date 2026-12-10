package com.example.entrust.smime;

import iaik.asn1.structures.AlgorithmID;
import iaik.smime.EncryptedContent;
import iaik.x509.X509Certificate;

import javax.activation.DataHandler;
import javax.activation.FileDataSource;
import javax.mail.Message;
import javax.mail.MessagingException;
import javax.mail.Session;
import javax.mail.Transport;
import javax.mail.internet.InternetAddress;
import javax.mail.internet.MimeBodyPart;
import javax.mail.internet.MimeMessage;
import javax.mail.internet.MimeMultipart;
import java.io.File;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;

/**
 * Builds a single S/MIME (application/pkcs7-mime; smime-type=enveloped-data) message that is
 * encrypted once with an AES-256 content key, which is then wrapped with the RSA public key
 * of every group member, so each member can decrypt the same message.
 */
public final class GroupSmimeMailer {

    /** Where to address the encrypted message. */
    public enum AddressMode {
        /** To: the group/list address; the mail server fans it out. */
        GROUP,
        /** Bcc: every resolved member individually (hides the member list). */
        MEMBERS_BCC
    }

    private final Session mailSession;
    private final EntrustSession entrust;

    public GroupSmimeMailer(Session mailSession, EntrustSession entrust) {
        this.mailSession = mailSession;
        this.entrust = entrust;
    }

    public MimeMessage buildEncryptedMessage(String from, String groupEmail, AddressMode mode,
                                             List<Recipient> recipients, String subject,
                                             String body, List<File> attachments) throws Exception {
        if (recipients.isEmpty()) {
            throw new IllegalArgumentException("No recipients with valid encryption certificates");
        }

        MimeMessage message = new MimeMessage(mailSession);
        message.setFrom(new InternetAddress(from));
        if (mode == AddressMode.GROUP) {
            message.setRecipient(Message.RecipientType.TO, new InternetAddress(groupEmail));
        } else {
            message.setRecipients(Message.RecipientType.BCC, toAddresses(recipients));
        }
        message.setSubject(subject, "UTF-8"); // NOTE: the subject is NOT encrypted by S/MIME
        message.setSentDate(new Date());

        EncryptedContent encrypted = new EncryptedContent();
        if (attachments == null || attachments.isEmpty()) {
            encrypted.setText(body);
        } else {
            encrypted.setContent(buildMultipart(body, attachments));
        }

        encrypted.setEncryptionAlgorithm((AlgorithmID) AlgorithmID.aes256_CBC.clone(), 256);

        for (Recipient r : recipients) {
            encrypted.addRecipient(r.getEncryptionCertificate(),
                    (AlgorithmID) AlgorithmID.rsaEncryption.clone());
        }
        // Also encrypt for the sender so the Sent Items copy stays readable.
        X509Certificate own = entrust.getOwnEncryptionCertificate();
        if (own != null) {
            encrypted.addRecipient(own, (AlgorithmID) AlgorithmID.rsaEncryption.clone());
        }

        message.setContent(encrypted, encrypted.getContentType());
        encrypted.setHeaders(message); // Content-Disposition / Content-Transfer-Encoding
        message.saveChanges();
        return message;
    }

    public void send(MimeMessage message) throws MessagingException {
        Transport.send(message);
    }

    private static MimeMultipart buildMultipart(String body, List<File> attachments)
            throws MessagingException {
        MimeMultipart multipart = new MimeMultipart("mixed");

        MimeBodyPart textPart = new MimeBodyPart();
        textPart.setText(body, "UTF-8");
        multipart.addBodyPart(textPart);

        for (File file : attachments) {
            MimeBodyPart part = new MimeBodyPart();
            part.setDataHandler(new DataHandler(new FileDataSource(file)));
            part.setFileName(file.getName());
            multipart.addBodyPart(part);
        }
        return multipart;
    }

    private static InternetAddress[] toAddresses(List<Recipient> recipients)
            throws MessagingException {
        List<InternetAddress> list = new ArrayList<>();
        for (Recipient r : recipients) {
            list.add(new InternetAddress(r.getEmail()));
        }
        return list.toArray(new InternetAddress[0]);
    }
}
