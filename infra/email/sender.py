import logging
import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

from jinja2 import Environment, FileSystemLoader

from core.config import settings

log = logging.getLogger(__name__)


class BaseEmailSender:
    def __init__(self):
        self.conf = settings
        template_dir = os.path.dirname(__file__)
        self.jinja_env = Environment(loader=FileSystemLoader(template_dir))

    def _render(self, template_name: str, **context) -> str:
        template = self.jinja_env.get_template(template_name)
        return template.render(**context)

    def _create_message(
        self, subject: str, html: str, to_email: str
    ) -> MIMEMultipart:
        msg = MIMEMultipart("alternative")
        msg["Subject"] = subject
        msg["From"] = settings.smtp_from
        msg["To"] = to_email
        msg.attach(MIMEText(html, "html"))
        return msg

    def _send_raw(self, msg: MIMEMultipart) -> bool:
        try:
            host, port = settings.smtp_host, settings.smtp_port
            with smtplib.SMTP(host, port) as server:
                server.starttls()
                server.ehlo()
                server.login(settings.smtp_user, settings.smtp_password)
                server.send_message(msg)
            return True
        except Exception as e:
            log.error(
                "\n\n !!! --- ERROR --- !!! /mono/infra/email/sender.py "
                f"BaseEmailSender._send_raw send to={msg['To']} e={e}\n\n"
            )
            return False


class OTPSender(BaseEmailSender):
    def send(self, to_email: str, code: str) -> bool:
        html = self._render(
            "otp.html", subject=settings.otp_subject, code=code
        )
        msg = self._create_message(settings.otp_subject, html, to_email)
        return self._send_raw(msg)


class ManagerSender(BaseEmailSender):
    def send(self, to_email: str, link: str) -> bool:
        html = self._render(
            "manager.html", subject=settings.manager_subject, link=link
        )
        msg = self._create_message(settings.manager_subject, html, to_email)
        return self._send_raw(msg)